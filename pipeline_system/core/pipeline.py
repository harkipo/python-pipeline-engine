"""
Pipeline definition and management
"""

from typing import Dict, List, Any, Optional
from pydantic import BaseModel, Field
from enum import Enum
import uuid


class ExecutionMode(str, Enum):
    """Execution modes for pipeline stages"""
    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"


class TaskDependency(BaseModel):
    """Defines dependency between tasks"""
    task_id: str
    output_key: Optional[str] = None  # Specific output key to use, None for all outputs


class PipelineStage(BaseModel):
    """A stage in the pipeline containing one or more tasks"""
    stage_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    name: str
    execution_mode: ExecutionMode = ExecutionMode.SEQUENTIAL
    tasks: List[Dict[str, Any]]
    dependencies: List[TaskDependency] = Field(default_factory=list)
    timeout: Optional[int] = None  # Timeout in seconds


class Pipeline(BaseModel):
    """Main pipeline configuration"""
    pipeline_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    name: str
    description: Optional[str] = None
    stages: List[PipelineStage]
    global_timeout: Optional[int] = None
    retry_count: int = 0
    retry_delay: int = 5  # seconds
    
    class Config:
        use_enum_values = True


class PipelineContext(BaseModel):
    """Context for sharing data between pipeline stages"""
    pipeline_id: str
    stage_outputs: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    global_variables: Dict[str, Any] = Field(default_factory=dict)
    
    def add_stage_output(self, stage_id: str, outputs: Dict[str, Any]) -> None:
        """Add outputs from a completed stage"""
        self.stage_outputs[stage_id] = outputs
    
    def get_stage_output(self, stage_id: str) -> Optional[Dict[str, Any]]:
        """Get outputs from a specific stage"""
        return self.stage_outputs.get(stage_id)
    
    def get_dependency_output(self, dependency: TaskDependency) -> Optional[Any]:
        """Get output from a task dependency"""
        stage_output = self.get_stage_output(dependency.task_id)
        if not stage_output:
            return None
        
        if dependency.output_key:
            return stage_output.get(dependency.output_key)
        return stage_output
    
    def clear_context(self) -> None:
        """Clear all context data to save memory"""
        self.stage_outputs.clear()
        self.global_variables.clear()
