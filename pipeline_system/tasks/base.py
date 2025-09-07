"""
Base task classes and interfaces
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, Optional, List
from pydantic import BaseModel, Field
from enum import Enum
import uuid
import asyncio
from datetime import datetime


class TaskStatus(str, Enum):
    """Status of a task execution"""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"


class TaskType(str, Enum):
    """Types of tasks supported by the pipeline"""
    PYTHON = "python"
    API = "api"
    LLM = "llm"


class TaskResult(BaseModel):
    """Result of a task execution"""
    task_id: str
    status: TaskStatus
    output: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    execution_time: Optional[float] = None  # in seconds
    timestamp: datetime = Field(default_factory=datetime.now)
    
    class Config:
        use_enum_values = True


class BaseTask(ABC):
    """Base class for all pipeline tasks"""
    
    def __init__(self, task_id: str, name: str, config: Dict[str, Any]):
        self.task_id = task_id
        self.name = name
        self.config = config
        self.status = TaskStatus.PENDING
        self.result: Optional[TaskResult] = None
    
    @property
    @abstractmethod
    def task_type(self) -> TaskType:
        """Return the type of this task"""
        pass
    
    @abstractmethod
    async def execute(self, context: Dict[str, Any]) -> TaskResult:
        """
        Execute the task with the given context
        
        Args:
            context: Context containing outputs from previous tasks
            
        Returns:
            TaskResult containing the execution result
        """
        pass
    
    def validate_config(self) -> bool:
        """
        Validate the task configuration
        
        Returns:
            True if configuration is valid, False otherwise
        """
        return True
    
    def get_required_inputs(self) -> List[str]:
        """
        Get list of required input keys for this task
        
        Returns:
            List of required input keys
        """
        return []
    
    def prepare_context(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Prepare context for task execution by extracting required inputs
        
        Args:
            context: Full pipeline context
            
        Returns:
            Prepared context with required inputs
        """
        required_inputs = self.get_required_inputs()
        prepared_context = {}
        
        for input_key in required_inputs:
            if input_key in context:
                prepared_context[input_key] = context[input_key]
        
        return prepared_context
    
    async def run_with_timeout(self, context: Dict[str, Any], timeout: Optional[int] = None) -> TaskResult:
        """
        Run the task with optional timeout
        
        Args:
            context: Context for task execution
            timeout: Timeout in seconds
            
        Returns:
            TaskResult containing the execution result
        """
        start_time = datetime.now()
        self.status = TaskStatus.RUNNING
        
        try:
            if timeout:
                result = await asyncio.wait_for(
                    self.execute(context), 
                    timeout=timeout
                )
            else:
                result = await self.execute(context)
            
            execution_time = (datetime.now() - start_time).total_seconds()
            result.execution_time = execution_time
            
            self.status = result.status
            self.result = result
            return result
            
        except asyncio.TimeoutError:
            execution_time = (datetime.now() - start_time).total_seconds()
            result = TaskResult(
                task_id=self.task_id,
                status=TaskStatus.TIMEOUT,
                error=f"Task timed out after {timeout} seconds",
                execution_time=execution_time
            )
            self.status = TaskStatus.TIMEOUT
            self.result = result
            return result
            
        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            result = TaskResult(
                task_id=self.task_id,
                status=TaskStatus.FAILED,
                error=str(e),
                execution_time=execution_time
            )
            self.status = TaskStatus.FAILED
            self.result = result
            return result
