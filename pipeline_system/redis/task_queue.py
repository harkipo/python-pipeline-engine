"""
Redis-based task queue system for distributed pipeline execution
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Callable
from enum import Enum

from .redis_client import RedisClient
from ..tasks.base import BaseTask, TaskResult, TaskStatus
from ..tasks.python_task import PythonTask
from ..tasks.api_task import APITask
from ..tasks.llm_task import LLMTask

logger = logging.getLogger(__name__)


class TaskPriority(str, Enum):
    """Task priority levels"""
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    CRITICAL = "critical"


class QueueStatus(str, Enum):
    """Queue status"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"


class QueuedTask:
    """Represents a task in the queue"""
    
    def __init__(
        self,
        task_id: str,
        task_type: str,
        task_config: Dict[str, Any],
        priority: TaskPriority = TaskPriority.NORMAL,
        max_retries: int = 3,
        retry_delay: int = 5,
        timeout: Optional[int] = None,
        pipeline_id: Optional[str] = None,
        stage_id: Optional[str] = None
    ):
        self.task_id = task_id
        self.task_type = task_type
        self.task_config = task_config
        self.priority = priority
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self.pipeline_id = pipeline_id
        self.stage_id = stage_id
        self.created_at = datetime.now()
        self.status = QueueStatus.PENDING
        self.retry_count = 0
        self.worker_id: Optional[str] = None
        self.started_at: Optional[datetime] = None
        self.completed_at: Optional[datetime] = None
        self.result: Optional[TaskResult] = None
        self.error: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for Redis storage"""
        return {
            "task_id": self.task_id,
            "task_type": self.task_type,
            "task_config": self.task_config,
            "priority": self.priority.value,
            "max_retries": self.max_retries,
            "retry_delay": self.retry_delay,
            "timeout": self.timeout,
            "pipeline_id": self.pipeline_id,
            "stage_id": self.stage_id,
            "created_at": self.created_at.isoformat(),
            "status": self.status.value,
            "retry_count": self.retry_count,
            "worker_id": self.worker_id,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "result": self.result.to_dict() if self.result else None,
            "error": self.error
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "QueuedTask":
        """Create from dictionary"""
        task = cls(
            task_id=data["task_id"],
            task_type=data["task_type"],
            task_config=data["task_config"],
            priority=TaskPriority(data["priority"]),
            max_retries=data["max_retries"],
            retry_delay=data["retry_delay"],
            timeout=data.get("timeout"),
            pipeline_id=data.get("pipeline_id"),
            stage_id=data.get("stage_id")
        )
        
        task.created_at = datetime.fromisoformat(data["created_at"])
        task.status = QueueStatus(data["status"])
        task.retry_count = data["retry_count"]
        task.worker_id = data.get("worker_id")
        
        if data.get("started_at"):
            task.started_at = datetime.fromisoformat(data["started_at"])
        if data.get("completed_at"):
            task.completed_at = datetime.fromisoformat(data["completed_at"])
        
        if data.get("result"):
            task.result = TaskResult.from_dict(data["result"])
        
        task.error = data.get("error")
        return task


class TaskQueue:
    """Redis-based task queue with priority support"""
    
    def __init__(self, redis_client: RedisClient, queue_name: str = "pipeline_tasks"):
        self.redis = redis_client
        self.queue_name = queue_name
        self.priority_queues = {
            TaskPriority.CRITICAL: f"{queue_name}:critical",
            TaskPriority.HIGH: f"{queue_name}:high", 
            TaskPriority.NORMAL: f"{queue_name}:normal",
            TaskPriority.LOW: f"{queue_name}:low"
        }
        self.processing_queue = f"{queue_name}:processing"
        self.completed_queue = f"{queue_name}:completed"
        self.failed_queue = f"{queue_name}:failed"
        self.task_metadata = f"{queue_name}:metadata"
    
    async def enqueue_task(self, task: QueuedTask) -> bool:
        """Add task to queue"""
        try:
            # Store task metadata
            await self.redis.hset(
                self.task_metadata,
                task.task_id,
                task.to_dict()
            )
            
            # Add to priority queue
            priority_queue = self.priority_queues[task.priority]
            await self.redis.lpush(priority_queue, task.task_id)
            
            logger.info(f"Enqueued task {task.task_id} with priority {task.priority.value}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to enqueue task {task.task_id}: {e}")
            return False
    
    async def dequeue_task(self, worker_id: str) -> Optional[QueuedTask]:
        """Get next task from queue (highest priority first)"""
        try:
            # Check queues in priority order
            for priority in [TaskPriority.CRITICAL, TaskPriority.HIGH, TaskPriority.NORMAL, TaskPriority.LOW]:
                queue_name = self.priority_queues[priority]
                task_id = await self.redis.rpop(queue_name)
                
                if task_id:
                    # Get task metadata
                    task_data = await self.redis.hget(self.task_metadata, task_id)
                    if task_data:
                        task = QueuedTask.from_dict(task_data)
                        task.status = QueueStatus.PROCESSING
                        task.worker_id = worker_id
                        task.started_at = datetime.now()
                        
                        # Move to processing queue
                        await self.redis.lpush(self.processing_queue, task_id)
                        await self.redis.hset(self.task_metadata, task_id, task.to_dict())
                        
                        logger.info(f"Dequeued task {task_id} for worker {worker_id}")
                        return task
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to dequeue task: {e}")
            return None
    
    async def complete_task(self, task_id: str, result: TaskResult) -> bool:
        """Mark task as completed"""
        try:
            task_data = await self.redis.hget(self.task_metadata, task_id)
            if not task_data:
                return False
            
            task = QueuedTask.from_dict(task_data)
            task.status = QueueStatus.COMPLETED
            task.completed_at = datetime.now()
            task.result = result
            
            # Move from processing to completed
            await self.redis.lrem(self.processing_queue, 1, task_id)
            await self.redis.lpush(self.completed_queue, task_id)
            await self.redis.hset(self.task_metadata, task_id, task.to_dict())
            
            logger.info(f"Completed task {task_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to complete task {task_id}: {e}")
            return False
    
    async def fail_task(self, task_id: str, error: str, retry: bool = True) -> bool:
        """Mark task as failed"""
        try:
            task_data = await self.redis.hget(self.task_metadata, task_id)
            if not task_data:
                return False
            
            task = QueuedTask.from_dict(task_data)
            task.retry_count += 1
            task.error = error
            
            # Remove from processing queue
            await self.redis.lrem(self.processing_queue, 1, task_id)
            
            if retry and task.retry_count < task.max_retries:
                # Retry task
                task.status = QueueStatus.RETRYING
                await self.redis.hset(self.task_metadata, task_id, task.to_dict())
                
                # Schedule retry
                await asyncio.sleep(task.retry_delay)
                priority_queue = self.priority_queues[task.priority]
                await self.redis.lpush(priority_queue, task_id)
                
                logger.info(f"Retrying task {task_id} (attempt {task.retry_count}/{task.max_retries})")
            else:
                # Mark as permanently failed
                task.status = QueueStatus.FAILED
                task.completed_at = datetime.now()
                await self.redis.lpush(self.failed_queue, task_id)
                await self.redis.hset(self.task_metadata, task_id, task.to_dict())
                
                logger.error(f"Task {task_id} failed permanently after {task.retry_count} attempts")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to fail task {task_id}: {e}")
            return False
    
    async def get_task_status(self, task_id: str) -> Optional[QueueStatus]:
        """Get task status"""
        try:
            task_data = await self.redis.hget(self.task_metadata, task_id)
            if task_data:
                task = QueuedTask.from_dict(task_data)
                return task.status
            return None
        except Exception as e:
            logger.error(f"Failed to get status for task {task_id}: {e}")
            return None
    
    async def get_queue_stats(self) -> Dict[str, int]:
        """Get queue statistics"""
        try:
            stats = {}
            for priority, queue_name in self.priority_queues.items():
                stats[f"{priority.value}_pending"] = await self.redis.llen(queue_name)
            
            stats["processing"] = await self.redis.llen(self.processing_queue)
            stats["completed"] = await self.redis.llen(self.completed_queue)
            stats["failed"] = await self.redis.llen(self.failed_queue)
            
            return stats
        except Exception as e:
            logger.error(f"Failed to get queue stats: {e}")
            return {}


class TaskQueueManager:
    """Manages task queues and workers"""
    
    def __init__(self, redis_client: RedisClient, queue_name: str = "pipeline_tasks"):
        self.redis = redis_client
        self.queue = TaskQueue(redis_client, queue_name)
        self.workers: Dict[str, asyncio.Task] = {}
        self.worker_id = str(uuid.uuid4())
        self.running = False
    
    async def start_worker(self, task_processor: Callable[[QueuedTask], TaskResult]) -> None:
        """Start a worker to process tasks"""
        self.running = True
        worker_task = asyncio.create_task(
            self._worker_loop(task_processor)
        )
        self.workers[self.worker_id] = worker_task
        
        logger.info(f"Started worker {self.worker_id}")
    
    async def stop_worker(self) -> None:
        """Stop the worker"""
        self.running = False
        if self.worker_id in self.workers:
            self.workers[self.worker_id].cancel()
            try:
                await self.workers[self.worker_id]
            except asyncio.CancelledError:
                pass
            del self.workers[self.worker_id]
        
        logger.info(f"Stopped worker {self.worker_id}")
    
    async def _worker_loop(self, task_processor: Callable[[QueuedTask], TaskResult]) -> None:
        """Main worker loop"""
        while self.running:
            try:
                # Get next task
                task = await self.queue.dequeue_task(self.worker_id)
                
                if task:
                    try:
                        # Process task
                        result = await task_processor(task)
                        await self.queue.complete_task(task.task_id, result)
                    except Exception as e:
                        logger.error(f"Worker {self.worker_id} failed to process task {task.task_id}: {e}")
                        await self.queue.fail_task(task.task_id, str(e))
                else:
                    # No tasks available, wait a bit
                    await asyncio.sleep(1)
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Worker {self.worker_id} error: {e}")
                await asyncio.sleep(5)  # Wait before retrying
    
    async def enqueue_pipeline_task(
        self,
        task_id: str,
        task_type: str,
        task_config: Dict[str, Any],
        priority: TaskPriority = TaskPriority.NORMAL,
        pipeline_id: Optional[str] = None,
        stage_id: Optional[str] = None,
        timeout: Optional[int] = None
    ) -> bool:
        """Enqueue a pipeline task"""
        task = QueuedTask(
            task_id=task_id,
            task_type=task_type,
            task_config=task_config,
            priority=priority,
            pipeline_id=pipeline_id,
            stage_id=stage_id,
            timeout=timeout
        )
        
        return await self.queue.enqueue_task(task)
    
    async def get_queue_stats(self) -> Dict[str, int]:
        """Get queue statistics"""
        return await self.queue.get_queue_stats()
    
    async def cleanup_old_tasks(self, max_age_hours: int = 24) -> int:
        """Clean up old completed/failed tasks"""
        try:
            cutoff_time = datetime.now() - timedelta(hours=max_age_hours)
            cleaned_count = 0
            
            # Clean completed tasks
            completed_tasks = await self.redis.lrange(self.queue.completed_queue, 0, -1)
            for task_id in completed_tasks:
                task_data = await self.redis.hget(self.queue.task_metadata, task_id)
                if task_data:
                    task = QueuedTask.from_dict(task_data)
                    if task.completed_at and task.completed_at < cutoff_time:
                        await self.redis.lrem(self.queue.completed_queue, 1, task_id)
                        await self.redis.hdel(self.queue.task_metadata, task_id)
                        cleaned_count += 1
            
            # Clean failed tasks
            failed_tasks = await self.redis.lrange(self.queue.failed_queue, 0, -1)
            for task_id in failed_tasks:
                task_data = await self.redis.hget(self.queue.task_metadata, task_id)
                if task_data:
                    task = QueuedTask.from_dict(task_data)
                    if task.completed_at and task.completed_at < cutoff_time:
                        await self.redis.lrem(self.queue.failed_queue, 1, task_id)
                        await self.redis.hdel(self.queue.task_metadata, task_id)
                        cleaned_count += 1
            
            logger.info(f"Cleaned up {cleaned_count} old tasks")
            return cleaned_count
            
        except Exception as e:
            logger.error(f"Failed to cleanup old tasks: {e}")
            return 0
