# Setup and Installation Guide

## Prerequisites

### System Requirements
- **Python**: 3.8 or higher
- **Operating System**: Windows, macOS, or Linux
- **Memory**: Minimum 512MB RAM (2GB+ recommended)
- **Disk Space**: 100MB for installation

### Required Software
- Python 3.8+
- pip (Python package installer)
- Git (for cloning the repository)

## Installation Methods

### Method 1: Direct Installation (Recommended)

1. **Clone the repository**:
```bash
git clone <repository-url>
cd pipeline-system
```

2. **Create a virtual environment** (recommended):
```bash
# On Windows
python -m venv venv
venv\Scripts\activate

# On macOS/Linux
python3 -m venv venv
source venv/bin/activate
```

3. **Install dependencies**:
```bash
pip install -r requirements.txt
```

4. **Verify installation**:
```bash
python -c "import pipeline_system; print('Installation successful!')"
```

### Method 2: Development Installation

1. **Clone and setup**:
```bash
git clone <repository-url>
cd pipeline-system
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. **Install in development mode**:
```bash
pip install -e .
```

3. **Install development dependencies**:
```bash
pip install pytest pytest-asyncio
```

### Method 3: Using pip (if published)

```bash
pip install pipeline-system
```

## Configuration Setup

### 1. Environment Variables

Create a `.env` file in the project root (copy from `env.example`):

```bash
cp env.example .env
```

Edit the `.env` file with your configuration:

```env
# Email Configuration for Notifications
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_email@gmail.com
SMTP_PASSWORD=your_app_password
FROM_EMAIL=your_email@gmail.com
TO_EMAILS=recipient1@example.com,recipient2@example.com

# OpenAI API Configuration (for LLM tasks)
OPENAI_API_KEY=your_openai_api_key_here
OPENAI_BASE_URL=https://api.openai.com/v1

# Logging Configuration
LOG_LEVEL=INFO
LOG_FILE=pipeline_system.log
```

### 2. Email Configuration

#### Gmail Setup
1. Enable 2-factor authentication on your Gmail account
2. Generate an App Password:
   - Go to Google Account settings
   - Security → 2-Step Verification → App passwords
   - Generate password for "Mail"
   - Use this password in your `.env` file

#### Other Email Providers
- **Outlook/Hotmail**: Use `smtp-mail.outlook.com:587`
- **Yahoo**: Use `smtp.mail.yahoo.com:587`
- **Custom SMTP**: Configure according to your provider's settings

### 3. API Keys Setup

#### OpenAI API Key
1. Visit [OpenAI Platform](https://platform.openai.com/)
2. Create an account and get your API key
3. Add the key to your `.env` file

#### Other API Keys
- Add any other API keys you need for external services
- Ensure proper security practices (never commit keys to version control)

## Quick Start

### 1. Run Example Pipeline

```bash
# Run the simple example
python run_example.py

# Or run a specific example
python main.py examples/simple_pipeline.json
```

### 2. Create Your First Pipeline

Create a file called `my_pipeline.json`:

```json
{
  "name": "My First Pipeline",
  "description": "A simple pipeline to get started",
  "stages": [
    {
      "name": "Hello World",
      "execution_mode": "sequential",
      "tasks": [
        {
          "id": "hello_task",
          "name": "Say Hello",
          "type": "python",
          "config": {
            "code": "message = 'Hello, Pipeline System!'",
            "output_key": "message"
          }
        }
      ]
    }
  ]
}
```

Run your pipeline:

```bash
python main.py my_pipeline.json
```

### 3. Run with Email Notifications

```bash
python main.py my_pipeline.json \
  --email-smtp smtp.gmail.com \
  --email-user your_email@gmail.com \
  --email-password your_app_password \
  --email-from your_email@gmail.com \
  --email-to recipient@example.com
```

## Testing the Installation

### 1. Run Unit Tests

```bash
# Run all tests
python -m pytest tests/ -v

# Run specific test categories
python -m pytest tests/test_pipeline_system.py::TestPythonTask -v
python -m pytest tests/test_pipeline_system.py::TestAPITask -v
python -m pytest tests/test_pipeline_system.py::TestLLMTask -v
```

### 2. Test Individual Components

```bash
# Test Python task
python -c "
import asyncio
from pipeline_system.tasks.python_task import PythonTask

async def test():
    task = PythonTask('test', 'Test', {'code': 'result = 42', 'output_key': 'result'})
    result = await task.execute({})
    print(f'Result: {result.output}')

asyncio.run(test())
"

# Test API task
python -c "
import asyncio
from pipeline_system.tasks.api_task import APITask

async def test():
    task = APITask('test', 'Test', {'url': 'https://httpbin.org/get', 'output_key': 'response'})
    result = await task.execute({})
    print(f'Status: {result.status}')

asyncio.run(test())
"
```

## Troubleshooting

### Common Installation Issues

#### 1. Python Version Issues
```bash
# Check Python version
python --version

# If version is too old, install Python 3.8+
# Windows: Download from python.org
# macOS: brew install python@3.9
# Linux: sudo apt install python3.9
```

#### 2. Virtual Environment Issues
```bash
# If virtual environment activation fails
python -m venv --clear venv
source venv/bin/activate  # or venv\Scripts\activate on Windows
pip install --upgrade pip
pip install -r requirements.txt
```

#### 3. Permission Issues
```bash
# On Linux/macOS, you might need sudo for global installation
sudo pip install -r requirements.txt

# Or use user installation
pip install --user -r requirements.txt
```

#### 4. Network Issues
```bash
# If pip fails due to network issues
pip install --trusted-host pypi.org --trusted-host pypi.python.org --trusted-host files.pythonhosted.org -r requirements.txt
```

### Runtime Issues

#### 1. Import Errors
```bash
# Ensure you're in the correct directory
pwd  # Should show pipeline-system directory

# Check if virtual environment is activated
which python  # Should show venv path

# Reinstall if needed
pip install --force-reinstall -r requirements.txt
```

#### 2. Configuration Errors
```bash
# Validate your JSON configuration
python -c "
import json
with open('your_config.json', 'r') as f:
    json.load(f)
print('JSON is valid')
"

# Check configuration schema
python -c "
from pipeline_system.config.parser import ConfigParser
pipeline = ConfigParser.parse_file('your_config.json')
print('Configuration is valid')
"
```

#### 3. Email Issues
```bash
# Test email configuration
python -c "
import smtplib
server = smtplib.SMTP('smtp.gmail.com', 587)
server.starttls()
server.login('your_email@gmail.com', 'your_app_password')
print('Email configuration works')
server.quit()
"
```

#### 4. API Issues
```bash
# Test API connectivity
python -c "
import requests
response = requests.get('https://httpbin.org/get', timeout=10)
print(f'API test: {response.status_code}')
"
```

## Development Setup

### 1. Install Development Dependencies

```bash
pip install pytest pytest-asyncio black flake8 mypy
```

### 2. Code Formatting

```bash
# Format code
black pipeline_system/ tests/

# Check code style
flake8 pipeline_system/ tests/

# Type checking
mypy pipeline_system/
```

### 3. Run Tests with Coverage

```bash
pip install pytest-cov
pytest --cov=pipeline_system tests/
```

## Production Deployment

### 1. Environment Setup

```bash
# Create production environment
python -m venv prod_env
source prod_env/bin/activate
pip install -r requirements.txt
```

### 2. Configuration

```bash
# Set production environment variables
export LOG_LEVEL=WARNING
export SMTP_SERVER=your_production_smtp
export SMTP_USERNAME=your_production_email
# ... other production settings
```

### 3. Process Management

```bash
# Using systemd (Linux)
sudo systemctl enable pipeline-system
sudo systemctl start pipeline-system

# Using supervisor
# Add configuration to /etc/supervisor/conf.d/pipeline-system.conf
```

### 4. Monitoring

```bash
# Check logs
tail -f pipeline_system.log

# Monitor system resources
htop  # or top
```

## Security Considerations

### 1. API Keys
- Never commit API keys to version control
- Use environment variables or secure key management
- Rotate keys regularly

### 2. Email Credentials
- Use app-specific passwords
- Enable 2-factor authentication
- Monitor email access logs

### 3. Network Security
- Use HTTPS for all external API calls
- Validate all inputs
- Implement rate limiting

### 4. Code Execution
- Python tasks run in a controlled environment
- Validate all user inputs
- Monitor execution logs

## Performance Optimization

### 1. Resource Limits
```bash
# Set memory limits
ulimit -v 2097152  # 2GB memory limit

# Set CPU limits
taskset -c 0-3 python main.py config.json  # Use cores 0-3
```

### 2. Parallel Execution
- Use parallel stages for independent tasks
- Monitor system resources during execution
- Adjust concurrency based on system capacity

### 3. Caching
- Cache API responses when appropriate
- Store large outputs externally
- Use streaming for large data processing

## Support and Maintenance

### 1. Regular Updates
```bash
# Update dependencies
pip install --upgrade -r requirements.txt

# Check for security updates
pip audit
```

### 2. Backup Configuration
```bash
# Backup your configurations
tar -czf pipeline_configs_backup.tar.gz examples/ *.json .env
```

### 3. Log Management
```bash
# Rotate logs
logrotate /etc/logrotate.d/pipeline-system

# Clean old logs
find . -name "*.log" -mtime +30 -delete
```

## Getting Help

### 1. Documentation
- Read the [README.md](README.md) for overview
- Check [API_REFERENCE.md](docs/API_REFERENCE.md) for detailed API docs
- Review [ARCHITECTURE.md](docs/ARCHITECTURE.md) for system design

### 2. Examples
- Look at files in the `examples/` directory
- Run `python run_example.py` to see working examples
- Check `tests/` for usage patterns

### 3. Community
- Create an issue in the repository
- Check existing issues for solutions
- Review the documentation thoroughly

### 4. Debugging
```bash
# Enable verbose logging
python main.py config.json --verbose

# Check system logs
tail -f pipeline_system.log

# Test individual components
python -c "from pipeline_system import *; print('All imports successful')"
```
