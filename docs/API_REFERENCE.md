# API Reference

## Core Classes

### PipelineExecutor

Main class for executing pipelines.

```python
class PipelineExecutor:
    def __init__(self, notifier: Optional[Callable] = None)
    async def execute_pipeline(self, pipeline: Pipeline, initial_context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]
    async def execute_pipeline_with_retry(self, pipeline: Pipeline, initial_context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]
    def stop_pipeline(self, pipeline_id: str) -> bool
```

#### Methods

##### `__init__(notifier=None)`
Initialize the pipeline executor.

**Parameters:**
- `notifier` (Optional[Callable]): Notification callback function

**Example:**
```python
executor = PipelineExecutor()
```

##### `execute_pipeline(pipeline, initial_context=None)`
Execute a pipeline once.

**Parameters:**
- `pipeline` (Pipeline): Pipeline configuration to execute
- `initial_context` (Optional[Dict[str, Any]]): Initial context variables

**Returns:**
- `Dict[str, Any]`: Pipeline execution results

**Example:**
```python
result = await executor.execute_pipeline(pipeline, {"input": "value"})
```

##### `execute_pipeline_with_retry(pipeline, initial_context=None)`
Execute a pipeline with retry logic.

**Parameters:**
- `pipeline` (Pipeline): Pipeline configuration to execute
- `initial_context` (Optional[Dict[str, Any]]): Initial context variables

**Returns:**
- `Dict[str, Any]`: Pipeline execution results

**Example:**
```python
result = await executor.execute_pipeline_with_retry(pipeline)
```

### Pipeline

Pipeline configuration class.

```python
class Pipeline(BaseModel):
    pipeline_id: str
    name: str
    description: Optional[str] = None
    stages: List[PipelineStage]
    global_timeout: Optional[int] = None
    retry_count: int = 0
    retry_delay: int = 5
```

#### Properties

- `pipeline_id`: Unique identifier for the pipeline
- `name`: Human-readable pipeline name
- `description`: Optional pipeline description
- `stages`: List of pipeline stages
- `global_timeout`: Global timeout in seconds
- `retry_count`: Number of retry attempts
- `retry_delay`: Delay between retries in seconds

### PipelineStage

Pipeline stage configuration.

```python
class PipelineStage(BaseModel):
    stage_id: str
    name: str
    execution_mode: ExecutionMode
    tasks: List[Dict[str, Any]]
    dependencies: List[TaskDependency] = []
    timeout: Optional[int] = None
```

#### Properties

- `stage_id`: Unique identifier for the stage
- `name`: Human-readable stage name
- `execution_mode`: Execution mode (sequential/parallel)
- `tasks`: List of task configurations
- `dependencies`: List of task dependencies
- `timeout`: Stage timeout in seconds

### PipelineContext

Context management for pipeline execution.

```python
class PipelineContext(BaseModel):
    pipeline_id: str
    stage_outputs: Dict[str, Dict[str, Any]] = {}
    global_variables: Dict[str, Any] = {}
```

#### Methods

##### `add_stage_output(stage_id, outputs)`
Add outputs from a completed stage.

**Parameters:**
- `stage_id` (str): Stage identifier
- `outputs` (Dict[str, Any]): Stage outputs

##### `get_stage_output(stage_id)`
Get outputs from a specific stage.

**Parameters:**
- `stage_id` (str): Stage identifier

**Returns:**
- `Optional[Dict[str, Any]]`: Stage outputs or None

##### `get_dependency_output(dependency)`
Get output from a task dependency.

**Parameters:**
- `dependency` (TaskDependency): Dependency configuration

**Returns:**
- `Optional[Any]`: Dependency output or None

##### `clear_context()`
Clear all context data to save memory.

## Task Classes

### BaseTask

Abstract base class for all tasks.

```python
class BaseTask(ABC):
    def __init__(self, task_id: str, name: str, config: Dict[str, Any])
    @property
    @abstractmethod
    def task_type(self) -> TaskType
    @abstractmethod
    async def execute(self, context: Dict[str, Any]) -> TaskResult
    def validate_config(self) -> bool
    def get_required_inputs(self) -> List[str]
    def prepare_context(self, context: Dict[str, Any]) -> Dict[str, Any]
    async def run_with_timeout(self, context: Dict[str, Any], timeout: Optional[int] = None) -> TaskResult
```

#### Methods

##### `execute(context)`
Execute the task with the given context.

**Parameters:**
- `context` (Dict[str, Any]): Context containing outputs from previous tasks

**Returns:**
- `TaskResult`: Task execution result

##### `validate_config()`
Validate the task configuration.

**Returns:**
- `bool`: True if configuration is valid

##### `get_required_inputs()`
Get list of required input keys for this task.

**Returns:**
- `List[str]`: List of required input keys

### PythonTask

Task for executing Python code.

```python
class PythonTask(BaseTask):
    def __init__(self, task_id: str, name: str, config: Dict[str, Any])
```

#### Configuration

```python
{
    "code": str,           # Python code to execute
    "inputs": List[str],   # Required input keys
    "output_key": str      # Output key name
}
```

**Example:**
```python
task = PythonTask("id", "name", {
    "code": "result = sum(input_data)",
    "inputs": ["input_data"],
    "output_key": "result"
})
```

### APITask

Task for making HTTP API calls.

```python
class APITask(BaseTask):
    def __init__(self, task_id: str, name: str, config: Dict[str, Any])
```

#### Configuration

```python
{
    "url": str,                    # API endpoint URL
    "method": str,                 # HTTP method (GET, POST, etc.)
    "headers": Dict[str, str],     # HTTP headers
    "params": Dict[str, Any],      # URL parameters
    "data": Dict[str, Any],        # Form data
    "json": Dict[str, Any],        # JSON payload
    "timeout": int,                # Request timeout
    "inputs": List[str],           # Required input keys
    "output_key": str,             # Output key name
    "response_format": str         # Response format (json, text, binary)
}
```

**Example:**
```python
task = APITask("id", "name", {
    "url": "https://api.example.com/data",
    "method": "GET",
    "params": {"key": "{{api_key}}"},
    "inputs": ["api_key"],
    "output_key": "response"
})
```

### LLMTask

Task for calling Large Language Models.

```python
class LLMTask(BaseTask):
    def __init__(self, task_id: str, name: str, config: Dict[str, Any])
```

#### Configuration

```python
{
    "provider": str,               # LLM provider (openai, anthropic, mock)
    "model": str,                  # Model name
    "prompt": str,                 # User prompt template
    "system_prompt": str,          # System prompt template
    "max_tokens": int,             # Maximum tokens
    "temperature": float,          # Temperature setting
    "api_key": str,                # API key
    "base_url": str,               # Base URL for API
    "inputs": List[str],           # Required input keys
    "output_key": str,             # Output key name
    "timeout": int                 # Request timeout
}
```

**Example:**
```python
task = LLMTask("id", "name", {
    "provider": "mock",
    "model": "gpt-3.5-turbo",
    "prompt": "Analyze: {text}",
    "inputs": ["text"],
    "output_key": "analysis"
})
```

## Configuration Parser

### ConfigParser

Parser for pipeline configuration files.

```python
class ConfigParser:
    @staticmethod
    def parse_file(file_path: Union[str, Path]) -> Pipeline
    @staticmethod
    def parse_dict(config_data: Dict[str, Any]) -> Pipeline
    @staticmethod
    def validate_config(config_data: Dict[str, Any]) -> bool
    @staticmethod
    def create_example_config() -> Dict[str, Any]
    @staticmethod
    def save_config(pipeline: Pipeline, file_path: Union[str, Path]) -> None
```

#### Methods

##### `parse_file(file_path)`
Parse a pipeline configuration from a JSON file.

**Parameters:**
- `file_path` (Union[str, Path]): Path to the JSON configuration file

**Returns:**
- `Pipeline`: Parsed pipeline object

**Example:**
```python
pipeline = ConfigParser.parse_file("config.json")
```

##### `parse_dict(config_data)`
Parse a pipeline configuration from a dictionary.

**Parameters:**
- `config_data` (Dict[str, Any]): Configuration dictionary

**Returns:**
- `Pipeline`: Parsed pipeline object

**Example:**
```python
pipeline = ConfigParser.parse_dict(config_dict)
```

##### `validate_config(config_data)`
Validate a configuration without creating Pipeline object.

**Parameters:**
- `config_data` (Dict[str, Any]): Configuration dictionary

**Returns:**
- `bool`: True if valid, False otherwise

## Notification System

### BaseNotifier

Abstract base class for notifications.

```python
class BaseNotifier(ABC):
    @abstractmethod
    async def notify(self, message: Dict[str, Any]) -> None
    def _format_message(self, message: Dict[str, Any]) -> str
```

### EmailNotifier

Email notification system.

```python
class EmailNotifier(BaseNotifier):
    def __init__(
        self,
        smtp_server: str,
        smtp_port: int,
        username: str,
        password: str,
        from_email: str,
        to_emails: List[str],
        use_tls: bool = True
    )
```

#### Parameters

- `smtp_server`: SMTP server hostname
- `smtp_port`: SMTP server port
- `username`: SMTP username
- `password`: SMTP password
- `from_email`: From email address
- `to_emails`: List of recipient email addresses
- `use_tls`: Whether to use TLS encryption

**Example:**
```python
notifier = EmailNotifier(
    smtp_server="smtp.gmail.com",
    smtp_port=587,
    username="user@gmail.com",
    password="password",
    from_email="user@gmail.com",
    to_emails=["recipient@example.com"]
)
```

## Data Models

### TaskResult

Result of a task execution.

```python
class TaskResult(BaseModel):
    task_id: str
    status: TaskStatus
    output: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    execution_time: Optional[float] = None
    timestamp: datetime
```

#### Properties

- `task_id`: Task identifier
- `status`: Task execution status
- `output`: Task output data
- `error`: Error message if failed
- `execution_time`: Execution time in seconds
- `timestamp`: Execution timestamp

### TaskStatus

Enumeration of task statuses.

```python
class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"
```

### TaskType

Enumeration of task types.

```python
class TaskType(str, Enum):
    PYTHON = "python"
    API = "api"
    LLM = "llm"
```

### ExecutionMode

Enumeration of execution modes.

```python
class ExecutionMode(str, Enum):
    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"
```

## Error Handling

### Common Exceptions

#### `ValueError`
Raised for invalid configuration or parameters.

#### `FileNotFoundError`
Raised when configuration file is not found.

#### `asyncio.TimeoutError`
Raised when task or pipeline times out.

#### `Exception`
Generic exceptions for task execution errors.

### Error Response Format

```python
{
    "task_id": str,
    "status": "failed",
    "error": str,
    "execution_time": float,
    "timestamp": datetime
}
```

## Usage Examples

### Basic Pipeline Execution

```python
import asyncio
from pipeline_system.core.executor import PipelineExecutor
from pipeline_system.config.parser import ConfigParser

async def main():
    # Load pipeline
    pipeline = ConfigParser.parse_file("config.json")
    
    # Create executor
    executor = PipelineExecutor()
    
    # Execute pipeline
    result = await executor.execute_pipeline(pipeline)
    print(f"Pipeline completed: {result['status']}")

asyncio.run(main())
```

### Pipeline with Notifications

```python
from pipeline_system.notifications.email_notifier import EmailNotifier

async def main():
    # Setup email notifier
    notifier = EmailNotifier(
        smtp_server="smtp.gmail.com",
        smtp_port=587,
        username="user@gmail.com",
        password="password",
        from_email="user@gmail.com",
        to_emails=["recipient@example.com"]
    )
    
    # Create executor with notifier
    executor = PipelineExecutor(notifier=notifier)
    
    # Execute pipeline
    pipeline = ConfigParser.parse_file("config.json")
    result = await executor.execute_pipeline(pipeline)
```

### Custom Task Creation

```python
from pipeline_system.tasks.python_task import PythonTask

# Create custom Python task
task = PythonTask("custom_task", "Custom Task", {
    "code": """
# Custom processing logic
result = {
    'processed': True,
    'data': input_data,
    'timestamp': '2024-01-01T00:00:00Z'
}
""",
    "inputs": ["input_data"],
    "output_key": "result"
})

# Execute task
context = {"input_data": [1, 2, 3, 4, 5]}
result = await task.execute(context)
print(result.output)
```
