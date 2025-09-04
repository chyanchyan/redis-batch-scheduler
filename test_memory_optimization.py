#!/usr/bin/env python3
"""
测试内存泄漏优化效果
"""
import asyncio
import time
import random
from batch_scheduler import BatchScheduler

# 创建测试用的调度器
scheduler = BatchScheduler(expire=5, lock_cleanup_interval=10)  # 5秒过期，10秒清理一次

@scheduler.register
async def test_task(x, delay=0.1):
    """测试任务，模拟一些计算"""
    await asyncio.sleep(delay)
    return x * x + random.randint(1, 100)

async def test_memory_optimization():
    """测试内存优化效果"""
    print("开始测试内存泄漏优化...")
    
    # 初始化调度器
    await scheduler.init()
    
    # 测试1: 正常任务执行
    print("\n=== 测试1: 正常任务执行 ===")
    start_time = time.time()
    
    # 执行一些任务
    tasks = []
    for i in range(20):
        task = asyncio.create_task(test_task(i, 0.1))
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    print(f"执行了20个任务，结果: {results[:5]}...")
    
    # 检查锁统计
    stats = scheduler.get_lock_stats()
    print(f"锁统计: {stats}")
    
    # 测试2: 重复任务（应该使用缓存）
    print("\n=== 测试2: 重复任务（缓存测试） ===")
    start_time = time.time()
    
    # 执行相同的任务
    tasks = []
    for i in range(10):
        task = asyncio.create_task(test_task(i, 0.1))  # 相同的参数
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    print(f"执行了10个重复任务，结果: {results[:5]}...")
    print(f"执行时间: {time.time() - start_time:.2f}秒")
    
    # 检查锁统计
    stats = scheduler.get_lock_stats()
    print(f"锁统计: {stats}")
    
    # 测试3: 等待锁清理
    print("\n=== 测试3: 等待锁清理 ===")
    print("等待15秒，观察锁的自动清理...")
    await asyncio.sleep(15)
    
    stats = scheduler.get_lock_stats()
    print(f"清理后锁统计: {stats}")
    
    # 测试4: 大量任务测试
    print("\n=== 测试4: 大量任务测试 ===")
    start_time = time.time()
    
    # 执行大量不同参数的任务
    tasks = []
    for i in range(50):
        x = random.randint(1, 100)
        task = asyncio.create_task(test_task(x, 0.05))
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    print(f"执行了50个任务，结果: {results[:5]}...")
    print(f"执行时间: {time.time() - start_time:.2f}秒")
    
    stats = scheduler.get_lock_stats()
    print(f"大量任务后锁统计: {stats}")
    
    # 测试5: 手动清理
    print("\n=== 测试5: 手动清理测试 ===")
    cleaned = await scheduler.cleanup_all_locks()
    print(f"手动清理了 {cleaned} 个锁")
    
    stats = scheduler.get_lock_stats()
    print(f"手动清理后锁统计: {stats}")
    
    print("\n=== 测试完成 ===")
    print("内存泄漏优化测试完成！")

async def test_concurrent_tasks():
    """测试并发任务处理"""
    print("\n=== 并发任务测试 ===")
    
    # 创建多个并发任务，使用相同参数
    tasks = []
    for i in range(10):
        task = asyncio.create_task(test_task(5, 1.0))  # 相同参数，1秒延迟
        tasks.append(task)
    
    start_time = time.time()
    results = await asyncio.gather(*tasks)
    end_time = time.time()
    
    print(f"10个并发相同任务执行时间: {end_time - start_time:.2f}秒")
    print(f"所有结果相同: {all(r == results[0] for r in results)}")
    print(f"结果: {results[0]}")
    
    stats = scheduler.get_lock_stats()
    print(f"并发测试后锁统计: {stats}")

if __name__ == "__main__":
    print("Redis批处理调度器 - 内存泄漏优化测试")
    print("=" * 50)
    
    # 运行测试
    asyncio.run(test_memory_optimization())
    asyncio.run(test_concurrent_tasks())
