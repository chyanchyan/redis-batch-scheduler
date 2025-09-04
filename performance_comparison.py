#!/usr/bin/env python3
"""
性能对比测试：优化前 vs 优化后
"""
import asyncio
import time
import psutil
import os
from typing import Dict, Any
from batch_scheduler import BatchScheduler

class MemoryMonitor:
    """内存监控器"""
    def __init__(self):
        self.process = psutil.Process(os.getpid())
        self.start_memory = self.get_memory_usage()
    
    def get_memory_usage(self):
        """获取当前内存使用量（MB）"""
        return self.process.memory_info().rss / 1024 / 1024
    
    def get_memory_delta(self):
        """获取内存增长量（MB）"""
        return self.get_memory_usage() - self.start_memory

# 创建优化后的调度器
scheduler_optimized = BatchScheduler(expire=10, lock_cleanup_interval=5)

@scheduler_optimized.register
async def heavy_task(x, complexity=1000):
    """模拟重计算任务"""
    result = 0
    for i in range(complexity):
        result += (x + i) ** 2
    await asyncio.sleep(0.01)  # 模拟I/O
    return result % 1000

async def simulate_workload(scheduler, task_count=100, duration=30):
    """模拟工作负载"""
    monitor = MemoryMonitor()
    start_time = time.time()
    completed_tasks = 0
    
    print(f"开始模拟工作负载: {task_count}个任务，持续{duration}秒")
    
    while time.time() - start_time < duration:
        # 创建一批任务
        batch_size = min(10, task_count - completed_tasks)
        if batch_size <= 0:
            break
            
        tasks = []
        for i in range(batch_size):
            x = (completed_tasks + i) % 20  # 重复参数，测试缓存效果
            task = asyncio.create_task(heavy_task(x))
            tasks.append(task)
        
        # 等待任务完成
        await asyncio.gather(*tasks)
        completed_tasks += batch_size
        
        # 每5秒报告一次状态
        if completed_tasks % 50 == 0:
            elapsed = time.time() - start_time
            memory_usage = monitor.get_memory_usage()
            memory_delta = monitor.get_memory_delta()
            stats = scheduler.get_lock_stats()
            
            print(f"已完成: {completed_tasks}个任务, "
                  f"耗时: {elapsed:.1f}s, "
                  f"内存: {memory_usage:.1f}MB (+{memory_delta:.1f}MB), "
                  f"锁数: {stats['total_locks']}")
    
    total_time = time.time() - start_time
    final_memory = monitor.get_memory_usage()
    memory_delta = monitor.get_memory_delta()
    final_stats = scheduler.get_lock_stats()
    
    return {
        "completed_tasks": completed_tasks,
        "total_time": total_time,
        "final_memory": final_memory,
        "memory_delta": memory_delta,
        "lock_stats": final_stats
    }

async def test_optimized_scheduler():
    """测试优化后的调度器"""
    print("\n" + "="*60)
    print("测试优化后的调度器（带内存泄漏防护）")
    print("="*60)
    
    await scheduler_optimized.init()
    
    # 运行工作负载
    result = await simulate_workload(scheduler_optimized, task_count=200, duration=60)
    
    print(f"\n优化后调度器结果:")
    print(f"  完成任务数: {result['completed_tasks']}")
    print(f"  总耗时: {result['total_time']:.2f}秒")
    print(f"  最终内存: {result['final_memory']:.1f}MB")
    print(f"  内存增长: {result['memory_delta']:.1f}MB")
    print(f"  最终锁数: {result['lock_stats']['total_locks']}")
    print(f"  过期锁数: {result['lock_stats']['expired_locks']}")
    
    return result

async def test_memory_cleanup():
    """测试内存清理效果"""
    print("\n" + "="*60)
    print("测试内存清理效果")
    print("="*60)
    
    # 执行一些任务
    tasks = []
    for i in range(30):
        task = asyncio.create_task(heavy_task(i % 10))
        tasks.append(task)
    
    await asyncio.gather(*tasks)
    
    # 检查清理前的状态
    stats_before = scheduler_optimized.get_lock_stats()
    print(f"清理前锁统计: {stats_before}")
    
    # 等待自动清理
    print("等待自动清理...")
    await asyncio.sleep(15)
    
    # 检查清理后的状态
    stats_after = scheduler_optimized.get_lock_stats()
    print(f"清理后锁统计: {stats_after}")
    
    # 手动清理
    cleaned = await scheduler_optimized.cleanup_all_locks()
    stats_manual = scheduler_optimized.get_lock_stats()
    print(f"手动清理了 {cleaned} 个锁")
    print(f"手动清理后锁统计: {stats_manual}")

async def main():
    """主测试函数"""
    print("Redis批处理调度器 - 内存泄漏优化性能测试")
    print("="*60)
    
    # 测试优化后的调度器
    await test_optimized_scheduler()
    
    # 测试内存清理
    await test_memory_cleanup()
    
    print("\n" + "="*60)
    print("测试完成！")
    print("="*60)

if __name__ == "__main__":
    asyncio.run(main())
