# 项目结构说明

```
redis-batch-scheduler/
├── README.md                    # 项目说明文档
├── requirements.txt             # Python依赖包
├── main.py                     # FastAPI Web服务入口
├── batch_scheduler.py          # 核心调度器实现
├── task_worker.py              # Celery任务工作器
├── test_memory_optimization.py # 内存优化测试
├── performance_comparison.py   # 性能对比测试
└── PROJECT_STRUCTURE.md        # 项目结构说明
```

## 文件说明

### 核心文件

- **`main.py`**: FastAPI Web服务，提供REST API接口
- **`batch_scheduler.py`**: 核心调度器类，实现缓存、锁管理、任务依赖
- **`task_worker.py`**: Celery分布式任务执行器

### 测试文件

- **`test_memory_optimization.py`**: 内存泄漏优化测试
- **`performance_comparison.py`**: 性能对比和压力测试

### 配置文件

- **`requirements.txt`**: Python包依赖列表
- **`README.md`**: 项目文档和使用说明

## 核心类说明

### BatchScheduler
- **功能**: 批处理任务调度核心
- **特性**: 缓存管理、锁管理、任务依赖、分布式支持

### LocalCache
- **功能**: 本地缓存实现
- **特性**: TTL支持、自动清理、线程安全

### LocalLockEntry
- **功能**: 锁条目管理
- **特性**: 生命周期管理、过期时间、统计信息

## 数据流

```
用户请求 → FastAPI → BatchScheduler → 缓存检查 → 任务执行 → 结果返回
                ↓
            Redis/Celery (分布式模式)
                ↓
            LocalCache (本地模式)
```

## 部署架构

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Web API   │    │  Scheduler  │    │   Redis     │
│  (FastAPI)  │◄──►│   (Core)    │◄──►│  (Cache)    │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       │                   │                   │
       ▼                   ▼                   ▼
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client    │    │   Worker    │    │   Celery    │
│ (Requests)  │    │  (Celery)   │    │  (Queue)    │
└─────────────┘    └─────────────┘    └─────────────┘
```
