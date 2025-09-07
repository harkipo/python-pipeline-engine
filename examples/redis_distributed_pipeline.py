#!/usr/bin/env python3
"""
Example of using Redis-enhanced distributed pipeline system
"""

import asyncio
import logging
from pathlib import Path

from pipeline_system.redis import RedisClient, TaskQueueManager, CacheManager, DistributedPipelineExecutor, RedisMonitor
from pipeline_system.redis.notification_system import RedisNotificationSystem, RedisEmailNotifier
from pipeline_system.config.parser import ConfigParser

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    """Main function demonstrating Redis-enhanced pipeline system"""
    
    # Initialize Redis client
    redis_client = RedisClient(
        host="localhost",
        port=6379,
        db=0,
        max_connections=10
    )
    
    try:
        # Connect to Redis
        await redis_client.connect()
        logger.info("Connected to Redis")
        
        # Initialize components
        queue_manager = TaskQueueManager(redis_client, "distributed_pipeline_tasks")
        cache_manager = CacheManager(redis_client, default_ttl=3600)
        distributed_executor = DistributedPipelineExecutor(
            redis_client=redis_client,
            queue_manager=queue_manager,
            cache_manager=cache_manager
        )
        
        # Initialize notification system
        notification_system = RedisNotificationSystem(redis_client, queue_manager)
        await notification_system.start()
        
        # Initialize email notifier (optional)
        email_notifier = RedisEmailNotifier(
            notification_system=notification_system,
            smtp_server="smtp.gmail.com",
            smtp_port=587,
            username="your_email@gmail.com",
            password="your_app_password",
            from_email="your_email@gmail.com",
            to_emails=["recipient@example.com"]
        )
        
        # Initialize monitoring
        monitor = RedisMonitor(redis_client, queue_manager, cache_manager)
        
        # Start worker
        await distributed_executor.start_worker()
        logger.info("Started distributed worker")
        
        # Load pipeline configuration
        config_file = Path("examples/parallel_pipeline.json")
        if not config_file.exists():
            logger.error(f"Configuration file not found: {config_file}")
            return
        
        pipeline = ConfigParser.parse_file(config_file)
        logger.info(f"Loaded pipeline: {pipeline.name}")
        
        # Execute pipeline in distributed mode
        logger.info("Starting distributed pipeline execution...")
        result = await distributed_executor.execute_pipeline_distributed(
            pipeline=pipeline,
            priority="normal"
        )
        
        logger.info("Pipeline completed successfully!")
        print("\n" + "="*60)
        print("DISTRIBUTED PIPELINE EXECUTION RESULTS")
        print("="*60)
        print(f"Pipeline: {pipeline.name}")
        print(f"Status: {result['status']}")
        print(f"Execution Mode: {result['execution_mode']}")
        print(f"Enqueued Tasks: {len(result.get('enqueued_tasks', []))}")
        
        # Get system statistics
        stats = await distributed_executor.get_system_stats()
        print(f"\nSystem Statistics:")
        print(f"Queue Stats: {stats.get('queue_stats', {})}")
        print(f"Cache Stats: {stats.get('cache_stats', {})}")
        print(f"Redis Info: {stats.get('redis_info', {})}")
        
        # Get performance summary
        performance = await monitor.get_performance_summary(hours=1)
        print(f"\nPerformance Summary:")
        print(f"Average OPS: {performance.get('average_ops_per_second', 0)}")
        print(f"Hit Rate: {performance.get('average_hit_rate_percent', 0)}%")
        print(f"Success Rate: {performance.get('success_rate_percent', 0)}%")
        
        # Get health status
        health = await monitor.get_health_status()
        print(f"\nHealth Status:")
        print(f"Overall Healthy: {health.get('overall_healthy', False)}")
        print(f"Alerts: {health.get('alerts', [])}")
        
        print("="*60)
        
    except Exception as e:
        logger.error(f"Error: {e}")
        raise
    
    finally:
        # Cleanup
        try:
            await distributed_executor.stop_worker()
            await notification_system.stop()
            await redis_client.disconnect()
            logger.info("Cleanup completed")
        except Exception as e:
            logger.error(f"Cleanup error: {e}")


async def demonstrate_caching():
    """Demonstrate Redis caching capabilities"""
    logger.info("Demonstrating Redis caching...")
    
    redis_client = RedisClient()
    await redis_client.connect()
    
    cache_manager = CacheManager(redis_client)
    
    # Cache some data
    await cache_manager.cache_data("test", "sample", {"message": "Hello, Redis!"}, ttl=60)
    
    # Retrieve cached data
    cached_data = await cache_manager.get_cached_data("test", "sample")
    logger.info(f"Cached data: {cached_data}")
    
    # Cache API response
    await cache_manager.cache_api_response(
        url="https://httpbin.org/json",
        params={},
        response={"test": "cached_api_response"},
        ttl=300
    )
    
    # Retrieve cached API response
    cached_api = await cache_manager.get_cached_api_response("https://httpbin.org/json", {})
    logger.info(f"Cached API response: {cached_api}")
    
    # Get cache statistics
    stats = await cache_manager.get_cache_stats()
    logger.info(f"Cache stats: {stats}")
    
    await redis_client.disconnect()


async def demonstrate_monitoring():
    """Demonstrate Redis monitoring capabilities"""
    logger.info("Demonstrating Redis monitoring...")
    
    redis_client = RedisClient()
    await redis_client.connect()
    
    queue_manager = TaskQueueManager(redis_client)
    cache_manager = CacheManager(redis_client)
    monitor = RedisMonitor(redis_client, queue_manager, cache_manager)
    
    # Collect metrics
    metrics = await monitor.collect_metrics()
    logger.info(f"Current metrics: {metrics}")
    
    # Get performance summary
    performance = await monitor.get_performance_summary(hours=1)
    logger.info(f"Performance summary: {performance}")
    
    # Get health status
    health = await monitor.get_health_status()
    logger.info(f"Health status: {health}")
    
    # Export metrics
    metrics_json = await monitor.export_metrics("json")
    logger.info(f"Exported metrics (first 200 chars): {metrics_json[:200]}...")
    
    await redis_client.disconnect()


if __name__ == "__main__":
    print("Redis-Enhanced Pipeline System Demo")
    print("="*50)
    
    # Run main demo
    asyncio.run(main())
    
    print("\n" + "="*50)
    print("Caching Demo")
    print("="*50)
    asyncio.run(demonstrate_caching())
    
    print("\n" + "="*50)
    print("Monitoring Demo")
    print("="*50)
    asyncio.run(demonstrate_monitoring())
