"""
Pipeline executor with support for sequential and parallel execution
"""

import asyncio
import logging
from typing import Dict, Any, List, Optional, Callable
from datetime import datetime

from .pipeline import Pipeline, PipelineStage, PipelineContext, ExecutionMode
from ..tasks.base import BaseTask, TaskType, TaskResult, TaskStatus
from ..tasks.python_task import PythonTask
from ..tasks.api_task import APITask
from ..tasks.llm_task import LLMTask


logger = logging.getLogger(__name__)


class PipelineExecutor:
    """Executes pipelines with support for sequential and parallel stages"""
    
    def __init__(self, notifier: Optional[Callable] = None):
        self.notifier = notifier
        self.running_pipelines: Dict[str, asyncio.Task] = {}
    
    def _create_task_from_config(self, task_config: Dict[str, Any]) -> BaseTask:
        """Create a task instance from configuration"""
        task_type = TaskType(task_config.get("type", "python"))
        task_id = task_config.get("id", f"task_{datetime.now().timestamp()}")
        task_name = task_config.get("name", f"Task {task_id}")
        
        # Extract the actual config from the task_config
        config = task_config.get("config", task_config)
        
        if task_type == TaskType.PYTHON:
            return PythonTask(task_id, task_name, config)
        elif task_type == TaskType.API:
            return APITask(task_id, task_name, config)
        elif task_type == TaskType.LLM:
            return LLMTask(task_id, task_name, config)
        else:
            raise ValueError(f"Unsupported task type: {task_type}")
    
    def _prepare_task_context(self, stage: PipelineStage, context: PipelineContext) -> Dict[str, Any]:
        """Prepare context for task execution"""
        task_context = context.global_variables.copy()
        
        # Add outputs from dependent tasks
        for dependency in stage.dependencies:
            dep_output = context.get_dependency_output(dependency)
            if dep_output is not None:
                if dependency.output_key:
                    task_context[dependency.output_key] = dep_output
                else:
                    # Merge all outputs from the dependency
                    if isinstance(dep_output, dict):
                        task_context.update(dep_output)
                    else:
                        task_context[dependency.task_id] = dep_output
        
        # Add outputs from all previous stages (for cross-stage data access)
        for stage_id, stage_outputs in context.stage_outputs.items():
            if isinstance(stage_outputs, dict):
                task_context.update(stage_outputs)
        
        
        return task_context
    
    async def _execute_task(self, task: BaseTask, context: Dict[str, Any], timeout: Optional[int] = None) -> TaskResult:
        """Execute a single task"""
        logger.info(f"Executing task: {task.name} ({task.task_id})")
        
        try:
            result = await task.run_with_timeout(context, timeout)
            logger.info(f"Task {task.name} completed with status: {result.status}")
            return result
        except Exception as e:
            logger.error(f"Task {task.name} failed with error: {str(e)}")
            return TaskResult(
                task_id=task.task_id,
                status=TaskStatus.FAILED,
                error=str(e)
            )
    
    async def _execute_stage_sequential(self, stage: PipelineStage, context: PipelineContext) -> Dict[str, Any]:
        """Execute tasks in a stage sequentially"""
        logger.info(f"Executing stage '{stage.name}' sequentially")
        stage_outputs = {}
        
        for task_config in stage.tasks:
            task = self._create_task_from_config(task_config)
            task_context = self._prepare_task_context(stage, context)
            
            result = await self._execute_task(task, task_context, stage.timeout)
            
            if result.status == TaskStatus.COMPLETED:
                if result.output:
                    stage_outputs.update(result.output)
            else:
                # If any task fails, the stage fails
                raise Exception(f"Task {task.name} failed: {result.error}")
        
        return stage_outputs
    
    async def _execute_stage_parallel(self, stage: PipelineStage, context: PipelineContext) -> Dict[str, Any]:
        """Execute tasks in a stage in parallel"""
        logger.info(f"Executing stage '{stage.name}' in parallel")
        
        # Create tasks
        tasks = []
        for task_config in stage.tasks:
            task = self._create_task_from_config(task_config)
            task_context = self._prepare_task_context(stage, context)
            tasks.append(self._execute_task(task, task_context, stage.timeout))
        
        # Execute all tasks in parallel
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Process results
        stage_outputs = {}
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                raise Exception(f"Task {i} failed: {str(result)}")
            
            if result.status == TaskStatus.COMPLETED:
                if result.output:
                    stage_outputs.update(result.output)
            else:
                raise Exception(f"Task {result.task_id} failed: {result.error}")
        return stage_outputs
    
    async def _execute_stage(self, stage: PipelineStage, context: PipelineContext) -> Dict[str, Any]:
        """Execute a pipeline stage"""
        logger.info(f"Starting stage: {stage.name}")
        
        try:
            if stage.execution_mode == ExecutionMode.SEQUENTIAL:
                stage_outputs = await self._execute_stage_sequential(stage, context)
            else:
                stage_outputs = await self._execute_stage_parallel(stage, context)
            
            # Add stage outputs to context
            context.add_stage_output(stage.stage_id, stage_outputs)
            
            # Notify about stage completion
            if self.notifier:
                await self.notifier({
                    "type": "stage_completed",
                    "pipeline_id": context.pipeline_id,
                    "stage_id": stage.stage_id,
                    "stage_name": stage.name,
                    "outputs": stage_outputs
                })
            
            logger.info(f"Stage '{stage.name}' completed successfully")
            return stage_outputs
            
        except Exception as e:
            logger.error(f"Stage '{stage.name}' failed: {str(e)}")
            
            # Notify about stage failure
            if self.notifier:
                await self.notifier({
                    "type": "stage_failed",
                    "pipeline_id": context.pipeline_id,
                    "stage_id": stage.stage_id,
                    "stage_name": stage.name,
                    "error": str(e)
                })
            
            raise
    
    async def execute_pipeline(self, pipeline: Pipeline, initial_context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Execute a complete pipeline
        
        Args:
            pipeline: Pipeline configuration to execute
            initial_context: Initial context variables
            
        Returns:
            Final pipeline outputs
        """
        pipeline_id = pipeline.pipeline_id
        logger.info(f"Starting pipeline execution: {pipeline.name} ({pipeline_id})")
        
        # Create pipeline context
        context = PipelineContext(pipeline_id=pipeline_id)
        if initial_context:
            context.global_variables.update(initial_context)
        
        # Notify about pipeline start
        if self.notifier:
            await self.notifier({
                "type": "pipeline_started",
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline.name,
                "stages_count": len(pipeline.stages)
            })
        
        try:
            # Execute each stage
            for stage in pipeline.stages:
                await self._execute_stage(stage, context)
            
            # Prepare final outputs (make copies to avoid clearing)
            final_outputs = {
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline.name,
                "status": "completed",
                "stage_outputs": context.stage_outputs.copy(),
                "global_variables": context.global_variables.copy()
            }
            
            # Notify about pipeline completion
            if self.notifier:
                await self.notifier({
                    "type": "pipeline_completed",
                    "pipeline_id": pipeline_id,
                    "pipeline_name": pipeline.name,
                    "outputs": final_outputs
                })
            
            # Clear context to save memory
            context.clear_context()
            
            logger.info(f"Pipeline '{pipeline.name}' completed successfully")
            return final_outputs
            
        except Exception as e:
            logger.error(f"Pipeline '{pipeline.name}' failed: {str(e)}")
            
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
    
    async def execute_pipeline_with_retry(self, pipeline: Pipeline, initial_context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Execute pipeline with retry logic
        
        Args:
            pipeline: Pipeline configuration to execute
            initial_context: Initial context variables
            
        Returns:
            Final pipeline outputs
        """
        last_exception = None
        
        for attempt in range(pipeline.retry_count + 1):
            try:
                if attempt > 0:
                    logger.info(f"Retrying pipeline execution (attempt {attempt + 1}/{pipeline.retry_count + 1})")
                    await asyncio.sleep(pipeline.retry_delay)
                
                return await self.execute_pipeline(pipeline, initial_context)
                
            except Exception as e:
                last_exception = e
                logger.warning(f"Pipeline execution attempt {attempt + 1} failed: {str(e)}")
        
        # All retries failed
        raise last_exception
    
    def stop_pipeline(self, pipeline_id: str) -> bool:
        """
        Stop a running pipeline
        
        Args:
            pipeline_id: ID of the pipeline to stop
            
        Returns:
            True if pipeline was stopped, False if not found
        """
        if pipeline_id in self.running_pipelines:
            task = self.running_pipelines[pipeline_id]
            task.cancel()
            del self.running_pipelines[pipeline_id]
            return True
        return False
