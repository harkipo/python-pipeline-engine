# Pipeline System

A high-performance, configurable pipeline system for executing tasks of three types:
- **Python Code Tasks**: Execute regular Python code with input/output handling
- **API Tasks**: Make external API calls with configurable parameters
- **LLM Tasks**: Call Large Language Models for AI-powered processing

## Features

- ✅ **Configurable JSON-based pipeline definitions**
- ✅ **Sequential and parallel task execution**
- ✅ **Context management** - outputs from previous tasks available to subsequent tasks
- ✅ **Email notifications** for pipeline progress updates
- ✅ **Retry logic** with configurable retry counts and delays
- ✅ **Timeout handling** for individual tasks and entire pipelines
- ✅ **Memory management** - context cleared after pipeline completion
- ✅ **Comprehensive logging** and error handling
- ✅ **Extensible architecture** for adding new task types

## Architecture

### Core Components

1. **Pipeline**: Defines the overall structure with stages and dependencies
2. **PipelineStage**: Contains one or more tasks with execution mode (sequential/parallel)
3. **Tasks**: Individual units of work (Python, API, LLM)
4. **PipelineExecutor**: Orchestrates pipeline execution
5. **Context Management**: Handles data flow between tasks
6. **Notification System**: Sends updates via email

### Task Types

#### Python Tasks
Execute arbitrary Python code with access to context variables:
```json
{
  "id": "data_processor",
  "name": "Process Data",
  "type": "python",
  "config": {
    "code": "result = sum(input_data) if isinstance(input_data, list) else input_data * 2",
    "inputs": ["input_data"],
    "output_key": "processed_result"
  }
}
```

#### API Tasks
Make HTTP requests to external APIs:
```json
{
  "id": "weather_api",
  "name": "Get Weather",
  "type": "api",
  "config": {
    "url": "https://api.openweathermap.org/data/2.5/weather",
    "method": "GET",
    "params": {
      "q": "{{city}}",
      "appid": "{{api_key}}"
    },
    "inputs": ["city", "api_key"],
    "output_key": "weather_data"
  }
}
```

#### LLM Tasks
Call Large Language Models for AI processing:
```json
{
  "id": "text_analyzer",
  "name": "Analyze Text",
  "type": "llm",
  "config": {
    "provider": "mock",
    "model": "gpt-3.5-turbo",
    "prompt": "Analyze this text: {text}",
    "system_prompt": "You are a helpful text analysis assistant.",
    "inputs": ["text"],
    "output_key": "analysis"
  }
}
```

## Installation

1. **Clone the repository**:
```bash
git clone <repository-url>
cd pipeline-system
```

2. **Install dependencies**:
```bash
pip install -r requirements.txt
```

3. **Optional: Install in development mode**:
```bash
pip install -e .
```

## Quick Start

### 1. Run an Example Pipeline

```bash
python run_example.py
```

This will execute the simple pipeline example that demonstrates all three task types.

### 2. Run a Custom Pipeline

```bash
python main.py examples/simple_pipeline.json
```

### 3. Run with Email Notifications

```bash
python main.py examples/simple_pipeline.json \
  --email-smtp smtp.gmail.com \
  --email-user your_email@gmail.com \
  --email-password your_app_password \
  --email-from your_email@gmail.com \
  --email-to recipient@example.com
```

## Configuration

### Pipeline Configuration Schema

```json
{
  "name": "Pipeline Name",
  "description": "Optional description",
  "stages": [
    {
      "name": "Stage Name",
      "execution_mode": "sequential|parallel",
      "tasks": [
        {
          "id": "task_id",
          "name": "Task Name",
          "type": "python|api|llm",
          "config": {
            // Task-specific configuration
          }
        }
      ],
      "dependencies": ["previous_task_id"],
      "timeout": 300
    }
  ],
  "global_timeout": 600,
  "retry_count": 2,
  "retry_delay": 10
}
```

### Environment Variables

Create a `.env` file (copy from `env.example`):

```bash
# Email Configuration
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_email@gmail.com
SMTP_PASSWORD=your_app_password
FROM_EMAIL=your_email@gmail.com
TO_EMAILS=recipient1@example.com,recipient2@example.com

# LLM Configuration
OPENAI_API_KEY=your_openai_api_key_here
```

## Examples

### Simple Sequential Pipeline

```json
{
  "name": "Data Processing Pipeline",
  "stages": [
    {
      "name": "Prepare Data",
      "execution_mode": "sequential",
      "tasks": [
        {
          "id": "data_prep",
          "name": "Prepare Data",
          "type": "python",
          "config": {
            "code": "data = [1, 2, 3, 4, 5]",
            "output_key": "data"
          }
        }
      ]
    },
    {
      "name": "Process Data",
      "execution_mode": "sequential",
      "tasks": [
        {
          "id": "process",
          "name": "Process Data",
          "type": "python",
          "config": {
            "code": "result = sum(data)",
            "inputs": ["data"],
            "output_key": "result"
          }
        }
      ],
      "dependencies": ["data_prep"]
    }
  ]
}
```

### Parallel Processing Pipeline

```json
{
  "name": "Parallel Analysis Pipeline",
  "stages": [
    {
      "name": "Parallel Analysis",
      "execution_mode": "parallel",
      "tasks": [
        {
          "id": "task1",
          "name": "Task 1",
          "type": "python",
          "config": {
            "code": "result1 = 42",
            "output_key": "result1"
          }
        },
        {
          "id": "task2",
          "name": "Task 2",
          "type": "python",
          "config": {
            "code": "result2 = 24",
            "output_key": "result2"
          }
        }
      ]
    }
  ]
}
```

## API Reference

### PipelineExecutor

Main class for executing pipelines:

```python
from pipeline_system.core.executor import PipelineExecutor
from pipeline_system.config.parser import ConfigParser

# Load pipeline
pipeline = ConfigParser.parse_file("config.json")

# Create executor
executor = PipelineExecutor()

# Execute pipeline
result = await executor.execute_pipeline(pipeline)
```

### Task Creation

```python
from pipeline_system.tasks.python_task import PythonTask
from pipeline_system.tasks.api_task import APITask
from pipeline_system.tasks.llm_task import LLMTask

# Python task
python_task = PythonTask("id", "name", {"code": "result = 42"})

# API task
api_task = APITask("id", "name", {"url": "https://api.example.com"})

# LLM task
llm_task = LLMTask("id", "name", {"prompt": "Hello {name}"})
```

## Testing

Run the test suite:

```bash
python -m pytest tests/ -v
```

Run specific test categories:

```bash
# Test Python tasks
python -m pytest tests/test_pipeline_system.py::TestPythonTask -v

# Test API tasks
python -m pytest tests/test_pipeline_system.py::TestAPITask -v

# Test LLM tasks
python -m pytest tests/test_pipeline_system.py::TestLLMTask -v
```

## Performance Considerations

### Memory Management
- Context is automatically cleared after pipeline completion
- Large outputs should be stored externally (files, databases)
- Use streaming for large data processing

### Parallel Execution
- Tasks in parallel stages run concurrently
- Use parallel execution for independent tasks
- Consider resource limits (CPU, memory, API rate limits)

### Timeout Configuration
- Set appropriate timeouts for each task type
- API tasks: 30-60 seconds typically
- LLM tasks: 60-300 seconds depending on complexity
- Python tasks: 10-30 seconds for most operations

## Error Handling

The system provides comprehensive error handling:

- **Task-level errors**: Individual task failures are captured and reported
- **Stage-level errors**: If any task in a stage fails, the stage fails
- **Pipeline-level errors**: Pipeline stops on first stage failure
- **Retry logic**: Configurable retries with exponential backoff
- **Timeout handling**: Tasks and pipelines can have timeout limits

## Extending the System

### Adding New Task Types

1. Create a new task class inheriting from `BaseTask`
2. Implement the `execute` method
3. Add the task type to the `TaskType` enum
4. Update the task factory in `PipelineExecutor`

### Custom Notifiers

1. Create a class inheriting from `BaseNotifier`
2. Implement the `notify` method
3. Use with `PipelineExecutor(notifier=your_notifier)`

## Troubleshooting

### Common Issues

1. **Import Errors**: Ensure all dependencies are installed
2. **Configuration Errors**: Validate JSON syntax and schema
3. **API Errors**: Check API keys and network connectivity
4. **Email Errors**: Verify SMTP settings and credentials

### Debug Mode

Enable verbose logging:

```bash
python main.py config.json --verbose
```

### Log Files

Check `pipeline_system.log` for detailed execution logs.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Ensure all tests pass
5. Submit a pull request

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Support

For issues and questions:
- Create an issue in the repository
- Check the documentation
- Review example configurations
