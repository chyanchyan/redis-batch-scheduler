import json
import hashlib
import asyncio
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Tuple
import time

try:
    import aioredis
    from celery import Celery
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False

# ---------------- Local Cache ----------------
class LocalCacheEntry:
    def __init__(self, value, expire_at: float):
        self.value = value
        self.expire_at = expire_at

class LocalLockEntry:
    def __init__(self, event: asyncio.Event, created_at: float, expire_at: float):
        self.event = event
        self.created_at = created_at
        self.expire_at = expire_at

class LocalCache:
    """支持 TTL 的本地缓存"""
    def __init__(self):
        self._cache: Dict[str, LocalCacheEntry] = {}
        self._lock = asyncio.Lock()

    async def get(self, key: str):
        async with self._lock:
            entry = self._cache.get(key)
            if entry and entry.expire_at > time.time():
                return entry.value
            elif entry:
                del self._cache[key]
            return None

    async def set(self, key: str, value: Any, ttl: int):
        async with self._lock:
            self._cache[key] = LocalCacheEntry(value, time.time() + ttl)

    async def cleanup_expired(self):
        """清理过期的缓存条目"""
        async with self._lock:
            current_time = time.time()
            expired_keys = [
                key for key, entry in self._cache.items() 
                if entry.expire_at <= current_time
            ]
            for key in expired_keys:
                del self._cache[key]
            return len(expired_keys)

# ---------------- BatchScheduler ----------------
class BatchScheduler:
    _registry: Dict[str, Callable] = {}

    def __init__(self, expire: int = 60, depends_on: Optional[List[Any]] = None, 
                 lock_cleanup_interval: int = 300):
        self.expire = expire
        self.depends_on = depends_on or []
        self._use_distributed = False
        self._local_cache = LocalCache()
        self._local_locks: Dict[str, LocalLockEntry] = {}
        self._lock_cleanup_interval = lock_cleanup_interval  # 锁清理间隔（秒）
        self._last_cleanup = time.time()
        self.redis = None
        self.celery_app = None

    async def init(self):
        if REDIS_AVAILABLE:
            try:
                self.redis = aioredis.from_url("redis://localhost:6379", decode_responses=True)
                await self.redis.ping()
                self.celery_app = Celery(
                    "tasks",
                    broker="redis://localhost:6379/1",
                    backend="redis://localhost:6379/2",
                )
                self._use_distributed = True
            except Exception:
                print("Warning: Redis/Celery not available, using local mode")
                self._use_distributed = False
        else:
            print("Warning: aioredis/Celery not installed, using local mode")
            self._use_distributed = False

    @classmethod
    def register(cls, func: Callable):
        cls._registry[func.__name__] = func
        return func

    async def _cleanup_expired_locks(self):
        """清理过期的锁"""
        current_time = time.time()
        expired_keys = []
        
        for key, lock_entry in self._local_locks.items():
            if lock_entry.expire_at <= current_time:
                expired_keys.append(key)
        
        for key in expired_keys:
            del self._local_locks[key]
        
        return len(expired_keys)

    async def _maybe_cleanup_locks(self):
        """定期清理锁，避免内存泄漏"""
        current_time = time.time()
        if current_time - self._last_cleanup >= self._lock_cleanup_interval:
            cleaned_count = await self._cleanup_expired_locks()
            self._last_cleanup = current_time
            if cleaned_count > 0:
                print(f"Cleaned up {cleaned_count} expired locks")

    def __call__(self, func: Callable):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            batch_id = self._make_batch_id(func.__name__, args, kwargs)
            cache_key = f"result:{batch_id}"
            lock_key = f"lock:{batch_id}"

            # 处理显式依赖
            for dep in self.depends_on:
                dep_name, dep_args, dep_kwargs = self._parse_dep(dep, args, kwargs)
                if dep_name not in self._registry:
                    raise ValueError(f"Dependency '{dep_name}' not registered")
                dep_func = self._registry[dep_name]
                await dep_func(*dep_args, **dep_kwargs)

            if self._use_distributed:
                result = await self.redis.get(cache_key)
                if result:
                    return json.loads(result)

                if await self.redis.setnx(lock_key, "processing"):
                    await self.redis.expire(lock_key, self.expire)
                    self.celery_app.send_task(
                        "run_task",
                        args=[func.__name__, args, kwargs, cache_key, self.expire]
                    )
                    return await self._wait_for_result_distributed(cache_key)
                else:
                    return await self._wait_for_result_distributed(cache_key)
            else:
                return await self._run_local_task(func, args, kwargs, cache_key)
        self.register(wrapper)
        return wrapper

    async def _run_local_task(self, func, args, kwargs, cache_key):
        # 定期清理过期的锁
        await self._maybe_cleanup_locks()
        
        cached = await self._local_cache.get(cache_key)
        if cached is not None:
            return cached

        lock_entry = self._local_locks.get(cache_key)
        if lock_entry is None:
            # 创建新的锁，设置过期时间
            lock = asyncio.Event()
            current_time = time.time()
            expire_at = current_time + self.expire + 60  # 锁比缓存多存活60秒
            lock_entry = LocalLockEntry(lock, current_time, expire_at)
            self._local_locks[cache_key] = lock_entry
            asyncio.create_task(self._execute_local_task(func, args, kwargs, cache_key, lock))

        await lock_entry.event.wait()
        result = await self._local_cache.get(cache_key)
        if result is not None:
            return result
        else:
            raise TimeoutError(f"Timeout waiting for local task {cache_key}")

    async def _execute_local_task(self, func, args, kwargs, cache_key, lock: asyncio.Event):
        try:
            result = await self._maybe_async(func, *args, **kwargs)
            await self._local_cache.set(cache_key, result, self.expire)
        finally:
            lock.set()
            # 任务完成后，延迟清理锁（给其他等待的任务一些时间）
            asyncio.create_task(self._delayed_lock_cleanup(cache_key))

    async def _delayed_lock_cleanup(self, cache_key: str, delay: int = 30):
        """延迟清理锁，给其他等待的任务一些时间"""
        await asyncio.sleep(delay)
        if cache_key in self._local_locks:
            del self._local_locks[cache_key]

    async def cleanup_all_locks(self):
        """手动清理所有锁"""
        cleaned_count = len(self._local_locks)
        self._local_locks.clear()
        return cleaned_count

    def get_lock_stats(self):
        """获取锁统计信息"""
        current_time = time.time()
        total_locks = len(self._local_locks)
        expired_locks = sum(
            1 for entry in self._local_locks.values() 
            if entry.expire_at <= current_time
        )
        return {
            "total_locks": total_locks,
            "expired_locks": expired_locks,
            "active_locks": total_locks - expired_locks,
            "last_cleanup": self._last_cleanup,
            "cleanup_interval": self._lock_cleanup_interval
        }

    async def _maybe_async(self, func, *args, **kwargs):
        if asyncio.iscoroutinefunction(func):
            return await func(*args, **kwargs)
        else:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(None, func, *args, **kwargs)

    async def _wait_for_result_distributed(self, cache_key):
        pubsub = self.redis.pubsub()
        await pubsub.subscribe(f"channel:{cache_key}")
        try:
            async for msg in pubsub.listen():
                if msg["type"] == "message":
                    return json.loads(msg["data"])
        finally:
            await pubsub.unsubscribe(f"channel:{cache_key}")

    @staticmethod
    def _make_batch_id(func_name: str, args, kwargs) -> str:
        param_str = json.dumps({"args": args, "kwargs": kwargs}, sort_keys=True, default=str)
        digest = hashlib.sha256(param_str.encode()).hexdigest()
        return f"{func_name}:{digest}"

    @staticmethod
    def _parse_dep(dep, args, kwargs) -> Tuple[str, Tuple, Dict]:
        if isinstance(dep, str):
            return dep, args, kwargs
        elif isinstance(dep, dict):
            dep_name, dep_param = next(iter(dep.items()))
            if callable(dep_param):
                dep_kwargs = dep_param(args, kwargs)
                return dep_name, (), dep_kwargs
            elif isinstance(dep_param, dict):
                return dep_name, (), dep_param
        raise ValueError(f"Invalid dependency format: {dep}")
