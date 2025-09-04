from celery import Celery
import asyncio
import importlib
import json
import aioredis

celery_app = Celery(
    "tasks",
    broker="redis://localhost:6379/1",
    backend="redis://localhost:6379/2",
)

@celery_app.task(name="run_task")
def run_task(func_name: str, args: tuple, kwargs: dict, cache_key: str, expire: int):
    async def _run():
        redis = aioredis.from_url("redis://localhost:6379", decode_responses=True)

        module = importlib.import_module("scheduler")  # BatchScheduler 所在模块名
        func = getattr(module, func_name)

        if asyncio.iscoroutinefunction(func):
            result = await func(*args, **kwargs)
        else:
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(None, func, *args, **kwargs)

        await redis.set(cache_key, json.dumps(result), ex=expire)
        await redis.publish(f"channel:{cache_key}", json.dumps(result))
        await redis.close()

    try:
        asyncio.run(_run())
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(_run())
        loop.close()
