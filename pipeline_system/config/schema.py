"""
JSON schema definitions for pipeline configuration
"""

from typing import Dict, Any, List, Optional, Union
from pydantic import BaseModel, Field, validator
from enum import Enum


class TaskTypeEnum(str, Enum):
    """Supported task types"""
    PYTHON = "python"
    API = "api"
    LLM = "llm"


class ExecutionModeEnum(str, Enum):
    """Execution modes"""
    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"


class TaskConfig(BaseModel):
    """Configuration for a single task"""
    id: str
    name: str
    type: TaskTypeEnum
    config: Dict[str, Any] = Field(default_factory=dict)
    
    @validator('config')
    def validate_config(cls, v, values):
        """Validate task-specific configuration"""
        task_type = values.get('type')
        
        if task_type == TaskTypeEnum.PYTHON:
            if 'code' not in v:
                raise ValueError("Python tasks must have 'code' in config")
        elif task_type == TaskTypeEnum.API:
            if 'url' not in v:
                raise ValueError("API tasks must have 'url' in config")
        elif task_type == TaskTypeEnum.LLM:
            if 'prompt' not in v:
                raise ValueError("LLM tasks must have 'prompt' in config")
        
        return v


class StageConfig(BaseModel):
    """Configuration for a pipeline stage"""
    id: Optional[str] = None
    name: str
    execution_mode: ExecutionModeEnum = ExecutionModeEnum.SEQUENTIAL
    tasks: List[TaskConfig]
    dependencies: List[str] = Field(default_factory=list)
    timeout: Optional[int] = None


class PipelineConfigSchema(BaseModel):
    """Complete pipeline configuration schema"""
    name: str
    description: Optional[str] = None
    stages: List[StageConfig]
    global_timeout: Optional[int] = None
    retry_count: int = 0
    retry_delay: int = 5
    
    @validator('stages')
    def validate_stages(cls, v):
        """Validate stage dependencies"""
        # Collect all task IDs from all stages
        all_task_ids = set()
        for stage in v:
            for task in stage.tasks:
                all_task_ids.add(task.id)
        
        # Validate dependencies (can be either stage IDs or task IDs)
        stage_ids = {stage.id for stage in v if stage.id}
        
        for stage in v:
            for dep_id in stage.dependencies:
                if dep_id not in stage_ids and dep_id not in all_task_ids:
                    raise ValueError(f"Dependency '{dep_id}' not found (must be stage ID or task ID)")
        
        return v


# Example configurations for different task types
PYTHON_TASK_EXAMPLE = {
    "id": "python_task_1",
    "name": "Data Processing",
    "type": "python",
    "config": {
        "code": """
# Process input data
result = sum(input_data) if isinstance(input_data, list) else input_data * 2
print(f"Processed result: {result}")
""",
        "inputs": ["input_data"],
        "output_key": "processed_result"
    }
}

API_TASK_EXAMPLE = {
    "id": "api_task_1", 
    "name": "Weather API Call",
    "type": "api",
    "config": {
        "url": "https://api.openweathermap.org/data/2.5/weather",
        "method": "GET",
        "params": {
            "q": "{{city}}",
            "appid": "{{api_key}}"
        },
        "inputs": ["city", "api_key"],
        "output_key": "weather_data",
        "timeout": 30
    }
}

LLM_TASK_EXAMPLE = {
    "id": "llm_task_1",
    "name": "Text Analysis",
    "type": "llm", 
    "config": {
        "provider": "mock",
        "model": "gpt-3.5-turbo",
        "prompt": "Analyze the following text and provide a summary: {text}",
        "system_prompt": "You are a helpful text analysis assistant.",
        "inputs": ["text"],
        "output_key": "analysis",
        "max_tokens": 500,
        "temperature": 0.7
    }
}

PIPELINE_EXAMPLE = {
    "name": "Sample Data Processing Pipeline",
    "description": "A sample pipeline that processes data, calls an API, and analyzes with LLM",
    "stages": [
        {
            "name": "Data Preparation",
            "execution_mode": "sequential",
            "tasks": [PYTHON_TASK_EXAMPLE]
        },
        {
            "name": "External Data Fetch",
            "execution_mode": "sequential", 
            "tasks": [API_TASK_EXAMPLE],
            "dependencies": ["python_task_1"]
        },
        {
            "name": "Analysis",
            "execution_mode": "sequential",
            "tasks": [LLM_TASK_EXAMPLE],
            "dependencies": ["api_task_1"]
        }
    ],
    "global_timeout": 300,
    "retry_count": 2,
    "retry_delay": 10
}
