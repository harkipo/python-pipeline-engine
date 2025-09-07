"""
Distributed pipeline executor using Redis queues
"""

import asyncio
import logging
import uuid
from typing import Dict, Any, List, Optional, Callable
from datetime import datetime

from .redis_client import RedisClient
from .task_queue import TaskQueueManager, QueuedTask, TaskPriority
from .cache_manager import CacheManager
from ..core.pipeline import Pipeline, PipelineStage, PipelineContext, ExecutionMode
from ..tasks.base import BaseTask, TaskType, TaskResult, TaskStatus
from ..tasks.python_task import PythonTask
from ..tasks.api_task import APITask
from ..tasks.llm_task import LLMTask

logger = logging.getLogger(__name__)


class DistributedPipelineExecutor:
    """Distributed pipeline executor using Redis queues"""
    
    def __init__(
        self,
        redis_client: RedisClient,
        queue_manager: Optional[TaskQueueManager] = None,
        cache_manager: Optional[CacheManager] = None,
        notifier: Optional[Callable] = None
    ):
        self.redis = redis_client
        self.queue_manager = queue_manager or TaskQueueManager(redis_client)
        self.cache_manager = cache_manager or CacheManager(redis_client)
        self.notifier = notifier
        self.running_pipelines: Dict[str, asyncio.Task] = {}
        self.worker_id = str(uuid.uuid4())
    
    def _create_task_from_config(self, task_config: Dict[str, Any]) -> BaseTask:
        """Create a task instance from configuration"""
        task_type = TaskType(task_config.get("type", "python"))
        task_id = task_config.get("id", f"task_{datetime.now().timestamp()}")
        task_name = task_config.get("name", f"Task {task_id}")
        
        if task_type == TaskType.PYTHON:
            return PythonTask(task_id, task_name, task_config)
        elif task_type == TaskType.API:
            return APITask(task_id, task_name, task_config)
        elif task_type == TaskType.LLM:
            return LLMTask(task_id, task_name, task_config)
        else:
            raise ValueError(f"Unsupported task type: {task_type}")
    
    async def _process_queued_task(self, queued_task: QueuedTask) -> TaskResult:
        """Process a queued task"""
        try:
            # Check cache first
            cached_result = await self.cache_manager.get_cached_task_result(queued_task.task_id)
            if cached_result:
                logger.info(f"Using cached result for task {queued_task.task_id}")
                return TaskResult(
                    task_id=queued_task.task_id,
                    status=TaskStatus.COMPLETED,
                    output=cached_result
                )
            
            # Create and execute task
            task = self._create_task_from_config(queued_task.task_config)
            
            # Prepare context (this would need to be passed from the pipeline context)
            context = {}  # In a real implementation, this would come from pipeline context
            
            # Execute task
            result = await task.run_with_timeout(context, queued_task.timeout)
            
            # Cache result if successful
            if result.status == TaskStatus.COMPLETED:
                await self.cache_manager.cache_task_result(queued_task.task_id, result.output)
            
            return result
            
        except Exception as e:
            logger.error(f"Failed to process queued task {queued_task.task_id}: {e}")
            return TaskResult(
                task_id=queued_task.task_id,
                status=TaskStatus.FAILED,
                error=str(e)
            )
    
    async def start_worker(self) -> None:
        """Start a worker to process queued tasks"""
        await self.queue_manager.start_worker(self._process_queued_task)
        logger.info(f"Started distributed worker {self.worker_id}")
    
    async def stop_worker(self) -> None:
        """Stop the worker"""
        await self.queue_manager.stop_worker()
        logger.info(f"Stopped distributed worker {self.worker_id}")
    
    async def execute_pipeline_distributed(
        self,
        pipeline: Pipeline,
        initial_context: Optional[Dict[str, Any]] = None,
        priority: TaskPriority = TaskPriority.NORMAL
    ) -> Dict[str, Any]:
        """
        Execute pipeline in distributed mode using Redis queues
        
        Args:
            pipeline: Pipeline configuration to execute
            initial_context: Initial context variables
            priority: Task priority level
            
        Returns:
            Pipeline execution results
        """
        pipeline_id = pipeline.pipeline_id
        logger.info(f"Starting distributed pipeline execution: {pipeline.name} ({pipeline_id})")
        
        # Create pipeline context
        context = PipelineContext(pipeline_id=pipeline_id)
        if initial_context:
            context.global_variables.update(initial_context)
        
        # Cache initial context
        await self.cache_manager.cache_pipeline_context(pipeline_id, context.global_variables)
        
        # Notify about pipeline start
        if self.notifier:
            await self.notifier({
                "type": "pipeline_started",
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline.name,
                "stages_count": len(pipeline.stages),
                "execution_mode": "distributed"
            })
        
        try:
            # Enqueue all tasks from all stages
            enqueued_tasks = []
            
            for stage in pipeline.stages:
                for task_config in stage.tasks:
                    task_id = task_config.get("id", f"task_{uuid.uuid4()}")
                    
                    # Enqueue task
                    success = await self.queue_manager.enqueue_pipeline_task(
                        task_id=task_id,
                        task_type=task_config.get("type", "python"),
                        task_config=task_config,
                        priority=priority,
                        pipeline_id=pipeline_id,
                        stage_id=stage.stage_id,
                        timeout=stage.timeout or pipeline.global_timeout
                    )
                    
                    if success:
                        enqueued_tasks.append(task_id)
                        logger.info(f"Enqueued task {task_id} for pipeline {pipeline_id}")
                    else:
                        raise Exception(f"Failed to enqueue task {task_id}")
            
            # Wait for all tasks to complete
            final_outputs = await self._wait_for_pipeline_completion(
                pipeline_id, enqueued_tasks, pipeline
            )
            
            # Prepare final results
            result = {
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline.name,
                "status": "completed",
                "execution_mode": "distributed",
                "stage_outputs": final_outputs,
                "global_variables": context.global_variables,
                "enqueued_tasks": enqueued_tasks
            }
            
            # Notify about pipeline completion
            if self.notifier:
                await self.notifier({
                    "type": "pipeline_completed",
                    "pipeline_id": pipeline_id,
                    "pipeline_name": pipeline.name,
                    "outputs": result
                })
            
            # Clear context
            context.clear_context()
            
            logger.info(f"Distributed pipeline '{pipeline.name}' completed successfully")
            return result
            
        except Exception as e:
            logger.error(f"Distributed pipeline '{pipeline.name}' failed: {str(e)}")
            
            # Notify about pipeline failure
            if self.notifier:
                await self.notifier({
                    "type": "pipeline_failed",
                    "pipeline_id": pipeline_id,
                    "pipeline_name": pipeline.name,
                    "error": str(e)
                })
            
            # Clear context even on failure
            context.clear_context()
            raise
    
    async def _wait_for_pipeline_completion(
        self,
        pipeline_id: str,
        enqueued_tasks: List[str],
        pipeline: Pipeline
    ) -> Dict[str, Any]:
        """Wait for all pipeline tasks to complete"""
        completed_tasks = set()
        failed_tasks = set()
        stage_outputs = {}
        
        # Subscribe to task completion events
        pubsub = await self.redis.subscribe(f"pipeline:{pipeline_id}:task_completed")
        
        try:
            while len(completed_tasks) + len(failed_tasks) < len(enqueued_tasks):
                # Check for completed tasks
                for task_id in enqueued_tasks:
                    if task_id in completed_tasks or task_id in failed_tasks:
                        continue
                    
                    status = await self.queue_manager.queue.get_task_status(task_id)
                    if status == "completed":
                        completed_tasks.add(task_id)
                        
                        # Get task result from cache
                        result = await self.cache_manager.get_cached_task_result(task_id)
                        if result:
                            # Find which stage this task belongs to
                            for stage in pipeline.stages:
                                for task_config in stage.tasks:
                                    if task_config.get("id") == task_id:
                                        if stage.stage_id not in stage_outputs:
                                            stage_outputs[stage.stage_id] = {}
                                        stage_outputs[stage.stage_id].update(result)
                                        break
                        
                        logger.info(f"Task {task_id} completed")
                        
                    elif status == "failed":
                        failed_tasks.add(task_id)
                        logger.error(f"Task {task_id} failed")
                
                # Wait a bit before checking again
                await asyncio.sleep(1)
            
            if failed_tasks:
                raise Exception(f"Pipeline failed due to failed tasks: {failed_tasks}")
            
            return stage_outputs
            
        finally:
            await pubsub.unsubscribe(f"pipeline:{pipeline_id}:task_completed")
    
    async def get_pipeline_status(self, pipeline_id: str) -> Dict[str, Any]:
        """Get status of a running pipeline"""
        try:
            # Get pipeline context from cache
            context = await self.cache_manager.get_cached_pipeline_context(pipeline_id)
            
            # Get queue statistics
            queue_stats = await self.queue_manager.get_queue_stats()
            
            return {
                "pipeline_id": pipeline_id,
                "context": context,
                "queue_stats": queue_stats,
                "worker_id": self.worker_id
            }
            
        except Exception as e:
            logger.error(f"Failed to get pipeline status for {pipeline_id}: {e}")
            return {}
    
    async def cancel_pipeline(self, pipeline_id: str) -> bool:
        """Cancel a running pipeline"""
        try:
            # This would need to be implemented based on how tasks are tracked
            # For now, we'll just clear the pipeline context
            await self.cache_manager.invalidate_cache(f"pipeline_context:{pipeline_id}")
            
            logger.info(f"Cancelled pipeline {pipeline_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to cancel pipeline {pipeline_id}: {e}")
            return False
    
    async def get_system_stats(self) -> Dict[str, Any]:
        """Get system statistics"""
        try:
            queue_stats = await self.queue_manager.get_queue_stats()
            cache_stats = await self.cache_manager.get_cache_stats()
            redis_info = await self.redis.info()
            
            return {
                "queue_stats": queue_stats,
                "cache_stats": cache_stats,
                "redis_info": {
                    "connected_clients": redis_info.get("connected_clients", 0),
                    "used_memory": redis_info.get("used_memory", 0),
                    "total_commands_processed": redis_info.get("total_commands_processed", 0),
                    "uptime_in_seconds": redis_info.get("uptime_in_seconds", 0)
                },
                "worker_id": self.worker_id,
                "running_pipelines": len(self.running_pipelines)
            }
            
        except Exception as e:
            logger.error(f"Failed to get system stats: {e}")
            return {}
    
    async def cleanup_old_data(self, max_age_hours: int = 24) -> Dict[str, int]:
        """Clean up old pipeline data"""
        try:
            # Clean up old tasks
            cleaned_tasks = await self.queue_manager.cleanup_old_tasks(max_age_hours)
            
            # Clean up expired cache
            cleaned_cache = await self.cache_manager.cleanup_expired_cache()
            
            return {
                "cleaned_tasks": cleaned_tasks,
                "cleaned_cache_entries": cleaned_cache
            }
            
        except Exception as e:
            logger.error(f"Failed to cleanup old data: {e}")
            return {"cleaned_tasks": 0, "cleaned_cache_entries": 0}
