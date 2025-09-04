#!/usr/bin/env python3
"""
Redis批处理调度器快速启动脚本
"""
import subprocess
import sys
import time
import os
from pathlib import Path

def check_redis():
    """检查Redis服务是否运行"""
    try:
        import redis
        r = redis.Redis(host='localhost', port=6379, db=0)
        r.ping()
        print("✅ Redis服务运行正常")
        return True
    except Exception as e:
        print(f"❌ Redis服务未运行: {e}")
        return False

def install_dependencies():
    """安装依赖包"""
    print("📦 安装依赖包...")
    try:
        subprocess.run([sys.executable, "-m", "pip", "install", "-r", "requirements.txt"], 
                      check=True, capture_output=True)
        print("✅ 依赖包安装完成")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ 依赖包安装失败: {e}")
        return False

def start_celery_worker():
    """启动Celery Worker"""
    print("🚀 启动Celery Worker...")
    try:
        # 在后台启动Celery Worker
        process = subprocess.Popen([
            sys.executable, "-m", "celery", 
            "-A", "task_worker", 
            "worker", 
            "--loglevel=info"
        ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        print("✅ Celery Worker已启动")
        return process
    except Exception as e:
        print(f"❌ Celery Worker启动失败: {e}")
        return None

def start_web_server():
    """启动Web服务器"""
    print("🌐 启动Web服务器...")
    try:
        subprocess.run([
            sys.executable, "-m", "uvicorn", 
            "main:app", 
            "--reload", 
            "--host", "0.0.0.0", 
            "--port", "8000"
        ])
    except KeyboardInterrupt:
        print("\n👋 服务已停止")
    except Exception as e:
        print(f"❌ Web服务器启动失败: {e}")

def main():
    """主函数"""
    print("🚀 Redis批处理调度器启动脚本")
    print("=" * 50)
    
    # 检查当前目录
    if not Path("main.py").exists():
        print("❌ 请在项目根目录运行此脚本")
        sys.exit(1)
    
    # 安装依赖
    if not install_dependencies():
        sys.exit(1)
    
    # 检查Redis
    if not check_redis():
        print("💡 请先启动Redis服务:")
        print("   docker run -d -p 6379:6379 redis:latest")
        print("   或")
        print("   redis-server")
        sys.exit(1)
    
    # 启动Celery Worker
    celery_process = start_celery_worker()
    if not celery_process:
        sys.exit(1)
    
    try:
        # 等待一下让Celery启动
        time.sleep(2)
        
        # 启动Web服务器
        start_web_server()
    finally:
        # 清理Celery进程
        if celery_process:
            celery_process.terminate()
            print("🛑 Celery Worker已停止")

if __name__ == "__main__":
    main()
