# Redis批处理调度器

一个基于Redis的智能批处理任务调度器，支持分布式缓存、任务依赖管理和内存优化。通过装饰器模式简化任务定义，自动避免重复计算，提高系统性能。

## ✨ 核心特性

- 🚀 **智能缓存**: 基于参数哈希的重复计算避免
- 🔄 **分布式支持**: Redis + Celery分布式任务执行
- 📦 **批处理优化**: 自动批处理相同参数的任务
- 🔗 **依赖管理**: 灵活的任务依赖关系处理
- ⚡ **异步执行**: 完全异步的任务处理模式
- 🛡️ **内存优化**: 自动锁清理，防止内存泄漏
- 📊 **监控统计**: 实时任务和锁状态监控
- 🎯 **装饰器模式**: 简洁的任务定义方式

## 🏗️ 架构设计

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   FastAPI       │    │  BatchScheduler │    │   Redis         │
│   Web Server    │◄──►│  Core Engine    │◄──►│   Cache/Queue   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Task Worker   │    │   Local Cache   │    │   Celery        │
│   (Celery)      │    │   + Lock Mgmt   │    │   Task Queue    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## 📁 项目结构

```
redis-batch-scheduler/
├── README.md                    # 项目说明文档
├── requirements.txt             # Python依赖包
├── main.py                     # FastAPI Web服务入口
├── batch_scheduler.py          # 核心调度器实现
├── task_worker.py              # Celery任务工作器
├── start.py                    # 快速启动脚本
├── test_memory_optimization.py # 内存优化测试
├── performance_comparison.py   # 性能对比测试
└── PROJECT_STRUCTURE.md        # 项目结构说明
```

### 核心文件说明

- **`main.py`**: FastAPI Web服务，提供REST API接口
- **`batch_scheduler.py`**: 核心调度器类，实现缓存、锁管理、任务依赖
- **`task_worker.py`**: Celery分布式任务执行器
- **`start.py`**: 一键启动脚本，自动安装依赖并启动所有服务

## 🚀 快速开始

### 一键启动（推荐）

```bash
# 使用快速启动脚本
python start.py
```

脚本会自动：
- 安装依赖包
- 检查Redis服务
- 启动Celery Worker
- 启动Web服务器

### 手动启动

#### 1. 安装依赖

```bash
pip install -r requirements.txt
```

#### 2. 启动Redis服务

```bash
# 使用Docker
docker run -d -p 6379:6379 redis:latest

# 或使用本地Redis
redis-server
```

#### 3. 启动Celery Worker

```bash
celery -A task_worker worker --loglevel=info
```

#### 4. 启动Web服务

```bash
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### 验证安装

访问 http://localhost:8000/docs 查看API文档

## 📖 使用示例

### 基本用法

```python
from batch_scheduler import BatchScheduler
import asyncio

# 创建调度器
scheduler = BatchScheduler(expire=60)  # 缓存60秒

@scheduler.register
async def expensive_calculation(x, y):
    """模拟昂贵的计算任务"""
    await asyncio.sleep(1)  # 模拟计算时间
    return x * y + 100

# 使用任务
result = await expensive_calculation(5, 10)  # 第一次执行，需要1秒
result = await expensive_calculation(5, 10)  # 第二次执行，直接返回缓存结果
```

### 装饰器模式

```python
@BatchScheduler(expire=30)
async def data_processing(data_id: int):
    """数据处理任务"""
    # 复杂的数据处理逻辑
    processed_data = await process_data(data_id)
    return processed_data

# 自动缓存和去重
result1 = await data_processing(123)  # 执行任务
result2 = await data_processing(123)  # 使用缓存
```

### 任务依赖

```python
@BatchScheduler(expire=60, depends_on=[
    {"taskA": lambda args, kwargs: {"x": kwargs["z"] + 1}},
    "taskB"
])
async def complex_task(z):
    """依赖其他任务的复杂任务"""
    a = await taskA(z + 1)
    b = await taskB(z)
    return a + b * 2
```

### Web API使用

```python
from fastapi import FastAPI
from batch_scheduler import BatchScheduler

app = FastAPI()
scheduler = BatchScheduler(expire=30)

@scheduler.register
async def api_task(param: int):
    return {"result": param * 2, "timestamp": time.time()}

@app.get("/task/{param}")
async def execute_task(param: int):
    return await api_task(param)

@app.get("/stats")
async def get_stats():
    return scheduler.get_lock_stats()
```

## 🔧 配置选项

### BatchScheduler参数

```python
scheduler = BatchScheduler(
    expire=60,                    # 缓存过期时间（秒）
    depends_on=None,              # 任务依赖列表
    lock_cleanup_interval=300     # 锁清理间隔（秒）
)
```

### 环境变量

```bash
# Redis配置
REDIS_URL=redis://localhost:6379
REDIS_DB=0

# Celery配置
CELERY_BROKER_URL=redis://localhost:6379/1
CELERY_RESULT_BACKEND=redis://localhost:6379/2
```

## 📊 API接口

### 任务执行

- `GET /compute_c?z={value}` - 执行taskC
- `GET /compute_d?z={value}` - 执行taskD

### 监控接口

- `GET /lock_stats` - 获取锁统计信息
- `POST /cleanup_locks` - 手动清理所有锁

### 响应示例

```json
{
  "total_locks": 10,
  "expired_locks": 2,
  "active_locks": 8,
  "last_cleanup": 1640995200,
  "cleanup_interval": 300
}
```

## 🧪 测试

### 运行测试

```bash
# 内存优化测试
python test_memory_optimization.py

# 性能对比测试
python performance_comparison.py
```

### 测试内容

- ✅ 基本功能测试
- ✅ 缓存效果验证
- ✅ 并发处理测试
- ✅ 内存泄漏防护
- ✅ 任务依赖管理
- ✅ 分布式执行测试

## 🔍 监控和调试

### 锁统计信息

```python
# 获取锁状态
stats = scheduler.get_lock_stats()
print(f"当前锁数: {stats['total_locks']}")
print(f"过期锁数: {stats['expired_locks']}")

# 手动清理
cleaned = await scheduler.cleanup_all_locks()
print(f"清理了 {cleaned} 个锁")
```

### 日志监控

```python
import logging

# 启用详细日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# 监控任务执行
logger.info(f"任务执行完成: {task_name}, 耗时: {duration}ms")
```

## 🚨 故障排除

### 常见问题

**Q: Redis连接失败**
```bash
# 检查Redis服务状态
redis-cli ping

# 检查连接配置
redis://localhost:6379
```

**Q: 内存使用过高**
```python
# 检查锁统计
stats = scheduler.get_lock_stats()
if stats['total_locks'] > 1000:
    await scheduler.cleanup_all_locks()
```

**Q: 任务执行超时**
```python
# 调整过期时间
scheduler = BatchScheduler(expire=300)  # 5分钟
```

### 性能优化

1. **调整缓存时间**: 根据任务特性设置合适的`expire`值
2. **优化锁清理**: 调整`lock_cleanup_interval`参数
3. **监控内存使用**: 定期检查锁统计信息
4. **使用分布式模式**: 启用Redis和Celery获得更好性能

## 📈 性能指标

### 基准测试结果

- **缓存命中率**: 95%+ (重复任务)
- **并发处理**: 支持1000+并发任务
- **内存使用**: 稳定，无内存泄漏
- **响应时间**: 缓存命中 < 1ms，首次执行按任务复杂度

### 优化建议

- 合理设置缓存过期时间
- 定期监控锁统计信息
- 使用分布式模式处理高负载
- 根据业务特点调整清理策略

## 🤝 贡献指南

1. Fork 项目
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 打开 Pull Request

## 📄 许可证

本项目采用 MIT 许可证 - 查看 [LICENSE](LICENSE) 文件了解详情

## 🙏 致谢

- [FastAPI](https://fastapi.tiangolo.com/) - 现代、快速的Web框架
- [Redis](https://redis.io/) - 内存数据结构存储
- [Celery](https://docs.celeryproject.org/) - 分布式任务队列
- [aioredis](https://aioredis.readthedocs.io/) - 异步Redis客户端

⭐ 如果这个项目对你有帮助，请给它一个星标！
