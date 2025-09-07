# Redis Integration for Pipeline System

## Overview

The Redis integration significantly enhances the pipeline system with distributed processing, intelligent caching, real-time monitoring, and scalable queuing mechanisms. This document covers the Redis-based features and how to use them effectively.

## 🚀 Key Benefits

### Performance Improvements
- **Distributed Processing**: Tasks can be executed across multiple workers
- **Intelligent Caching**: Results cached to avoid redundant computations
- **Queue-based Execution**: Non-blocking task processing with priority support
- **Real-time Monitoring**: Comprehensive metrics and health monitoring

### Scalability Features
- **Horizontal Scaling**: Add more workers to handle increased load
- **Load Balancing**: Automatic task distribution across available workers
- **Fault Tolerance**: Task retry mechanisms and failure handling
- **Resource Optimization**: Efficient memory and CPU usage

## 🏗️ Architecture

### Core Components

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Redis Client  │    │  Task Queue     │    │ Cache Manager   │
│                 │    │  Manager        │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │ Distributed     │
                    │ Executor        │
                    └─────────────────┘
                                 │
                    ┌─────────────────┐
                    │ Notification    │
                    │ System          │
                    └─────────────────┘
                                 │
                    ┌─────────────────┐
                    │ Monitoring      │
                    │ System          │
                    └─────────────────┘
```

### Data Flow

1. **Pipeline Submission** → Task Queue → Worker Processing
2. **Task Execution** → Result Caching → Context Updates
3. **Event Publishing** → Notification System → Email Alerts
4. **Metrics Collection** → Monitoring System → Health Checks

## 📦 Installation and Setup

### 1. Install Redis

#### Ubuntu/Debian
```bash
sudo apt update
sudo apt install redis-server
sudo systemctl start redis-server
sudo systemctl enable redis-server
```

#### macOS
```bash
brew install redis
brew services start redis
```

#### Windows
Download from [Redis for Windows](https://github.com/microsoftarchive/redis/releases)

#### Docker
```bash
docker run -d -p 6379:6379 --name redis redis:latest
```

### 2. Install Python Dependencies

```bash
pip install redis>=4.5.0 aioredis>=2.0.0 celery>=5.3.0 rq>=1.15.0
```

### 3. Configure Redis Connection

```python
from pipeline_system.redis import RedisClient

redis_client = RedisClient(
    host="localhost",
    port=6379,
    db=0,
    password=None,  # Set if Redis has password
    max_connections=10
)

await redis_client.connect()
```

## 🔧 Core Features

### 1. Task Queue System

#### Priority-based Queuing
```python
from pipeline_system.redis import TaskQueueManager, TaskPriority

queue_manager = TaskQueueManager(redis_client)

# Enqueue high-priority task
await queue_manager.enqueue_pipeline_task(
    task_id="urgent_task",
    task_type="python",
    task_config={"code": "result = 42"},
    priority=TaskPriority.HIGH
)

# Enqueue normal-priority task
await queue_manager.enqueue_pipeline_task(
    task_id="normal_task",
    task_type="api",
    task_config={"url": "https://api.example.com"},
    priority=TaskPriority.NORMAL
)
```

#### Worker Management
```python
# Start worker
await queue_manager.start_worker(task_processor_function)

# Get queue statistics
stats = await queue_manager.get_queue_stats()
print(f"Pending tasks: {stats['normal_pending']}")
print(f"Processing: {stats['processing']}")
print(f"Completed: {stats['completed']}")
```

### 2. Intelligent Caching

#### Task Result Caching
```python
from pipeline_system.redis import CacheManager

cache_manager = CacheManager(redis_client, default_ttl=3600)

# Cache task result
await cache_manager.cache_task_result(
    task_id="expensive_task",
    result={"computed_value": 12345},
    ttl=7200  # 2 hours
)

# Retrieve cached result
cached_result = await cache_manager.get_cached_task_result("expensive_task")
if cached_result:
    print("Using cached result!")
```

#### API Response Caching
```python
# Cache API response
await cache_manager.cache_api_response(
    url="https://api.weather.com/current",
    params={"city": "New York"},
    response={"temperature": 72, "humidity": 65},
    ttl=1800  # 30 minutes
)

# Retrieve cached API response
cached_response = await cache_manager.get_cached_api_response(
    url="https://api.weather.com/current",
    params={"city": "New York"}
)
```

#### LLM Response Caching
```python
# Cache LLM response
await cache_manager.cache_llm_response(
    provider="openai",
    model="gpt-3.5-turbo",
    prompt="Explain quantum computing",
    system_prompt="You are a helpful assistant",
    response="Quantum computing is...",
    ttl=86400  # 24 hours
)

# Retrieve cached LLM response
cached_response = await cache_manager.get_cached_llm_response(
    provider="openai",
    model="gpt-3.5-turbo",
    prompt="Explain quantum computing",
    system_prompt="You are a helpful assistant"
)
```

### 3. Distributed Pipeline Execution

#### Basic Usage
```python
from pipeline_system.redis import DistributedPipelineExecutor

distributed_executor = DistributedPipelineExecutor(
    redis_client=redis_client,
    queue_manager=queue_manager,
    cache_manager=cache_manager
)

# Start worker
await distributed_executor.start_worker()

# Execute pipeline in distributed mode
result = await distributed_executor.execute_pipeline_distributed(
    pipeline=pipeline,
    priority=TaskPriority.NORMAL
)
```

#### Advanced Configuration
```python
# Execute with custom priority
result = await distributed_executor.execute_pipeline_distributed(
    pipeline=pipeline,
    initial_context={"user_id": "12345"},
    priority=TaskPriority.HIGH
)

# Get pipeline status
status = await distributed_executor.get_pipeline_status(pipeline_id)

# Cancel pipeline
success = await distributed_executor.cancel_pipeline(pipeline_id)
```

### 4. Real-time Notifications

#### Redis Pub/Sub Notifications
```python
from pipeline_system.redis.notification_system import RedisNotificationSystem

notification_system = RedisNotificationSystem(redis_client)

# Start notification system
await notification_system.start()

# Subscribe to events
async def handle_pipeline_event(event_data):
    print(f"Pipeline event: {event_data}")

notification_system.subscribe("pipeline_events", handle_pipeline_event)

# Publish events
await notification_system.publish_pipeline_event(
    event_type="pipeline_completed",
    pipeline_id="pipeline_123",
    data={"status": "success"}
)
```

#### Email Notifications
```python
from pipeline_system.redis.notification_system import RedisEmailNotifier

email_notifier = RedisEmailNotifier(
    notification_system=notification_system,
    smtp_server="smtp.gmail.com",
    smtp_port=587,
    username="your_email@gmail.com",
    password="your_app_password",
    from_email="your_email@gmail.com",
    to_emails=["admin@company.com", "dev@company.com"]
)

# Email notifications are sent automatically based on events
```

### 5. Monitoring and Metrics

#### System Monitoring
```python
from pipeline_system.redis import RedisMonitor

monitor = RedisMonitor(redis_client, queue_manager, cache_manager)

# Collect current metrics
metrics = await monitor.collect_metrics()
print(f"Redis memory usage: {metrics['redis']['used_memory_human']}")
print(f"Cache hit rate: {metrics['performance']['hit_rate']}%")

# Get performance summary
performance = await monitor.get_performance_summary(hours=24)
print(f"Average OPS: {performance['average_ops_per_second']}")
print(f"Success rate: {performance['success_rate_percent']}%")

# Get health status
health = await monitor.get_health_status()
print(f"System healthy: {health['overall_healthy']}")
print(f"Alerts: {health['alerts']}")
```

#### Continuous Monitoring
```python
# Start continuous monitoring
monitoring_task = asyncio.create_task(
    monitor.start_monitoring(interval_seconds=60)
)

# Export metrics
metrics_json = await monitor.export_metrics("json")
metrics_csv = await monitor.export_metrics("csv")
```

## 🚀 Performance Optimization

### 1. Connection Pooling
```python
redis_client = RedisClient(
    host="localhost",
    port=6379,
    max_connections=20,  # Increase for high load
    decode_responses=True
)
```

### 2. Cache TTL Optimization
```python
# Short TTL for frequently changing data
await cache_manager.cache_data("realtime", "stock_price", data, ttl=60)

# Long TTL for stable data
await cache_manager.cache_data("static", "user_profile", data, ttl=86400)
```

### 3. Queue Priority Management
```python
# Use appropriate priorities
TaskPriority.CRITICAL  # For urgent tasks
TaskPriority.HIGH      # For important tasks
TaskPriority.NORMAL    # For regular tasks
TaskPriority.LOW       # For background tasks
```

### 4. Worker Scaling
```python
# Start multiple workers
workers = []
for i in range(4):  # 4 workers
    worker = DistributedPipelineExecutor(redis_client, queue_manager, cache_manager)
    await worker.start_worker()
    workers.append(worker)
```

## 📊 Monitoring and Alerting

### Key Metrics to Monitor

1. **Redis Performance**
   - Memory usage
   - Hit rate
   - Operations per second
   - Connected clients

2. **Queue Performance**
   - Pending tasks
   - Processing time
   - Failure rate
   - Throughput

3. **Cache Performance**
   - Hit rate
   - Memory usage
   - Entry count
   - TTL effectiveness

### Alerting Thresholds

```python
# Example alerting configuration
alerts = {
    "memory_usage": 90,      # Alert if > 90%
    "hit_rate": 80,          # Alert if < 80%
    "failure_rate": 10,      # Alert if > 10%
    "queue_size": 1000,      # Alert if > 1000 pending
    "response_time": 30      # Alert if > 30 seconds
}
```

## 🔧 Configuration Examples

### Production Configuration
```python
# Production Redis setup
redis_client = RedisClient(
    host="redis-cluster.company.com",
    port=6379,
    password="secure_password",
    max_connections=50,
    decode_responses=True
)

cache_manager = CacheManager(
    redis_client=redis_client,
    default_ttl=3600,  # 1 hour
    key_prefix="prod_pipeline_cache"
)

queue_manager = TaskQueueManager(
    redis_client=redis_client,
    queue_name="prod_pipeline_tasks"
)
```

### Development Configuration
```python
# Development Redis setup
redis_client = RedisClient(
    host="localhost",
    port=6379,
    max_connections=5,
    decode_responses=True
)

cache_manager = CacheManager(
    redis_client=redis_client,
    default_ttl=300,  # 5 minutes
    key_prefix="dev_pipeline_cache"
)
```

## 🛠️ Troubleshooting

### Common Issues

1. **Connection Errors**
   ```python
   # Check Redis connection
   try:
       await redis_client.redis.ping()
       print("Redis connected")
   except Exception as e:
       print(f"Redis connection failed: {e}")
   ```

2. **Memory Issues**
   ```python
   # Check memory usage
   info = await redis_client.info()
   print(f"Memory usage: {info['used_memory_human']}")
   
   # Clear cache if needed
   await cache_manager.clear_all_cache()
   ```

3. **Queue Backlog**
   ```python
   # Check queue status
   stats = await queue_manager.get_queue_stats()
   if stats['normal_pending'] > 1000:
       print("Queue backlog detected")
       # Scale up workers or investigate
   ```

### Performance Tuning

1. **Redis Configuration**
   ```bash
   # redis.conf optimizations
   maxmemory 2gb
   maxmemory-policy allkeys-lru
   tcp-keepalive 60
   timeout 300
   ```

2. **Connection Pool Tuning**
   ```python
   # Adjust based on load
   max_connections = min(100, cpu_count * 4)
   ```

3. **Cache Strategy**
   ```python
   # Use appropriate TTL values
   api_cache_ttl = 1800      # 30 minutes
   llm_cache_ttl = 86400     # 24 hours
   task_cache_ttl = 3600     # 1 hour
   ```

## 📈 Scaling Strategies

### Horizontal Scaling
1. **Multiple Workers**: Deploy workers on different machines
2. **Redis Cluster**: Use Redis Cluster for high availability
3. **Load Balancing**: Distribute pipeline execution across workers

### Vertical Scaling
1. **Increase Memory**: Add more RAM for Redis
2. **CPU Optimization**: Use faster CPUs for workers
3. **Network Optimization**: Use faster network connections

### Monitoring Scaling
1. **Metrics Collection**: Collect metrics from all workers
2. **Centralized Logging**: Aggregate logs from all components
3. **Alerting**: Set up comprehensive alerting system

## 🔒 Security Considerations

### Redis Security
```python
# Use authentication
redis_client = RedisClient(
    host="redis.company.com",
    password="strong_password",
    ssl=True  # Enable SSL if supported
)

# Use connection pooling
redis_client = RedisClient(
    max_connections=10,
    socket_keepalive=True,
    socket_keepalive_options={}
)
```

### Data Protection
```python
# Encrypt sensitive data before caching
import json
from cryptography.fernet import Fernet

key = Fernet.generate_key()
cipher = Fernet(key)

# Encrypt before caching
encrypted_data = cipher.encrypt(json.dumps(sensitive_data).encode())
await cache_manager.cache_data("secure", "sensitive", encrypted_data)
```

## 📚 Best Practices

1. **Cache Strategy**
   - Cache expensive operations
   - Use appropriate TTL values
   - Monitor cache hit rates
   - Implement cache invalidation

2. **Queue Management**
   - Use appropriate priorities
   - Monitor queue sizes
   - Implement retry logic
   - Handle failures gracefully

3. **Monitoring**
   - Set up comprehensive monitoring
   - Use appropriate alerting thresholds
   - Monitor key performance indicators
   - Regular health checks

4. **Resource Management**
   - Use connection pooling
   - Implement proper cleanup
   - Monitor resource usage
   - Scale based on demand

The Redis integration transforms the pipeline system into a high-performance, scalable, and robust platform capable of handling enterprise-level workloads with ease.
