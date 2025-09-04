from fastapi import FastAPI
from batch_scheduler import BatchScheduler
import time

app = FastAPI()
scheduler = BatchScheduler(expire=30)

# 初始化（可选异步调用）
import asyncio
asyncio.get_event_loop().run_until_complete(scheduler.init())

@scheduler.register
def taskA(x):
    time.sleep(1)
    return x + 1

@scheduler.register
def taskB(y):
    time.sleep(1)
    return y * 2

@BatchScheduler(expire=30)
async def taskC(z):
    a = await taskA(z)
    b = await taskB(z)
    return a + b + 10

@BatchScheduler(expire=30, depends_on=[{"taskA": lambda args, kwargs: {"x": kwargs["z"] + 1}}, "taskB"])
async def taskD(z):
    a = await taskA(z)
    b = await taskB(z)
    return a * b

@app.get("/compute_c")
async def compute_c(z: int):
    return await taskC(z)

@app.get("/compute_d")
async def compute_d(z: int):
    return await taskD(z)

@app.get("/lock_stats")
async def get_lock_stats():
    """获取锁统计信息"""
    return scheduler.get_lock_stats()

@app.post("/cleanup_locks")
async def cleanup_locks():
    """手动清理所有锁"""
    cleaned_count = await scheduler.cleanup_all_locks()
    return {"message": f"Cleaned up {cleaned_count} locks"}