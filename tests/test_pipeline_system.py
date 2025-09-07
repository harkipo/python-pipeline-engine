"""
Comprehensive tests for the pipeline system
"""

import asyncio
import pytest
import json
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_system.core.pipeline import Pipeline, PipelineStage, ExecutionMode
from pipeline_system.core.executor import PipelineExecutor
from pipeline_system.tasks.python_task import PythonTask
from pipeline_system.tasks.api_task import APITask
from pipeline_system.tasks.llm_task import LLMTask
from pipeline_system.config.parser import ConfigParser
from pipeline_system.notifications.email_notifier import EmailNotifier


class TestPythonTask:
    """Test Python task execution"""
    
    @pytest.mark.asyncio
    async def test_simple_python_task(self):
        """Test basic Python task execution"""
        task = PythonTask(
            "test_task",
            "Test Task",
            {
                "code": "result = 42",
                "output_key": "result"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "completed"
        assert result.output["result"] == 42
    
    @pytest.mark.asyncio
    async def test_python_task_with_context(self):
        """Test Python task with context variables"""
        task = PythonTask(
            "test_task",
            "Test Task",
            {
                "code": "result = input_value * 2",
                "inputs": ["input_value"],
                "output_key": "result"
            }
        )
        
        context = {"input_value": 21}
        result = await task.execute(context)
        
        assert result.status == "completed"
        assert result.output["result"] == 42
    
    @pytest.mark.asyncio
    async def test_python_task_error(self):
        """Test Python task with error"""
        task = PythonTask(
            "test_task",
            "Test Task",
            {
                "code": "result = undefined_variable",
                "output_key": "result"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "failed"
        assert "error" in result.error


class TestAPITask:
    """Test API task execution"""
    
    @pytest.mark.asyncio
    async def test_api_task_success(self):
        """Test successful API call"""
        task = APITask(
            "test_api",
            "Test API",
            {
                "url": "https://httpbin.org/get",
                "method": "GET",
                "output_key": "response"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "completed"
        assert "response" in result.output
        assert result.output["status_code"] == 200
    
    @pytest.mark.asyncio
    async def test_api_task_with_params(self):
        """Test API call with parameters"""
        task = APITask(
            "test_api",
            "Test API",
            {
                "url": "https://httpbin.org/get",
                "method": "GET",
                "params": {"test": "value"},
                "output_key": "response"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "completed"
        assert "response" in result.output
    
    @pytest.mark.asyncio
    async def test_api_task_timeout(self):
        """Test API task timeout"""
        task = APITask(
            "test_api",
            "Test API",
            {
                "url": "https://httpbin.org/delay/10",
                "method": "GET",
                "timeout": 1,
                "output_key": "response"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "timeout"


class TestLLMTask:
    """Test LLM task execution"""
    
    @pytest.mark.asyncio
    async def test_mock_llm_task(self):
        """Test mock LLM task"""
        task = LLMTask(
            "test_llm",
            "Test LLM",
            {
                "provider": "mock",
                "prompt": "Test prompt",
                "output_key": "response"
            }
        )
        
        result = await task.execute({})
        
        assert result.status == "completed"
        assert "response" in result.output
        assert "Mock LLM response" in result.output["response"]


class TestPipelineExecutor:
    """Test pipeline execution"""
    
    @pytest.mark.asyncio
    async def test_simple_pipeline(self):
        """Test simple sequential pipeline"""
        # Create a simple pipeline
        stage1 = PipelineStage(
            name="Stage 1",
            execution_mode=ExecutionMode.SEQUENTIAL,
            tasks=[{
                "id": "task1",
                "name": "Task 1",
                "type": "python",
                "config": {
                    "code": "result = 42",
                    "output_key": "result"
                }
            }]
        )
        
        stage2 = PipelineStage(
            name="Stage 2",
            execution_mode=ExecutionMode.SEQUENTIAL,
            tasks=[{
                "id": "task2",
                "name": "Task 2",
                "type": "python",
                "config": {
                    "code": "result = result + 1",
                    "inputs": ["result"],
                    "output_key": "final_result"
                }
            }],
            dependencies=[{"task_id": "task1"}]
        )
        
        pipeline = Pipeline(
            name="Test Pipeline",
            stages=[stage1, stage2]
        )
        
        executor = PipelineExecutor()
        result = await executor.execute_pipeline(pipeline)
        
        assert result["status"] == "completed"
        assert "stage_outputs" in result
    
    @pytest.mark.asyncio
    async def test_parallel_pipeline(self):
        """Test parallel execution"""
        stage = PipelineStage(
            name="Parallel Stage",
            execution_mode=ExecutionMode.PARALLEL,
            tasks=[
                {
                    "id": "task1",
                    "name": "Task 1",
                    "type": "python",
                    "config": {
                        "code": "result1 = 1",
                        "output_key": "result1"
                    }
                },
                {
                    "id": "task2",
                    "name": "Task 2",
                    "type": "python",
                    "config": {
                        "code": "result2 = 2",
                        "output_key": "result2"
                    }
                }
            ]
        )
        
        pipeline = Pipeline(
            name="Parallel Test Pipeline",
            stages=[stage]
        )
        
        executor = PipelineExecutor()
        result = await executor.execute_pipeline(pipeline)
        
        assert result["status"] == "completed"
        # Get the stage outputs from the first (and only) stage
        stage_outputs = list(result["stage_outputs"].values())[0]
        assert "result1" in stage_outputs
        assert "result2" in stage_outputs


class TestConfigParser:
    """Test configuration parsing"""
    
    def test_parse_valid_config(self):
        """Test parsing valid configuration"""
        config = {
            "name": "Test Pipeline",
            "stages": [
                {
                    "name": "Test Stage",
                    "execution_mode": "sequential",
                    "tasks": [
                        {
                            "id": "test_task",
                            "name": "Test Task",
                            "type": "python",
                            "config": {
                                "code": "result = 42",
                                "output_key": "result"
                            }
                        }
                    ]
                }
            ]
        }
        
        pipeline = ConfigParser.parse_dict(config)
        
        assert pipeline.name == "Test Pipeline"
        assert len(pipeline.stages) == 1
        assert pipeline.stages[0].name == "Test Stage"
    
    def test_parse_invalid_config(self):
        """Test parsing invalid configuration"""
        config = {
            "name": "Test Pipeline",
            "stages": [
                {
                    "name": "Test Stage",
                    "execution_mode": "sequential",
                    "tasks": [
                        {
                            "id": "test_task",
                            "name": "Test Task",
                            "type": "python",
                            "config": {
                                # Missing required 'code' field
                                "output_key": "result"
                            }
                        }
                    ]
                }
            ]
        }
        
        with pytest.raises(ValueError):
            ConfigParser.parse_dict(config)
    
    def test_parse_file(self):
        """Test parsing from file"""
        config = {
            "name": "Test Pipeline",
            "stages": [
                {
                    "name": "Test Stage",
                    "execution_mode": "sequential",
                    "tasks": [
                        {
                            "id": "test_task",
                            "name": "Test Task",
                            "type": "python",
                            "config": {
                                "code": "result = 42",
                                "output_key": "result"
                            }
                        }
                    ]
                }
            ]
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(config, f)
            temp_path = f.name
        
        try:
            pipeline = ConfigParser.parse_file(temp_path)
            assert pipeline.name == "Test Pipeline"
        finally:
            Path(temp_path).unlink()


class TestEmailNotifier:
    """Test email notification system"""
    
    @pytest.mark.asyncio
    async def test_email_notifier_creation(self):
        """Test email notifier creation"""
        notifier = EmailNotifier(
            smtp_server="smtp.gmail.com",
            smtp_port=587,
            username="test@example.com",
            password="test_password",
            from_email="test@example.com",
            to_emails=["recipient@example.com"]
        )
        
        assert notifier.smtp_server == "smtp.gmail.com"
        assert notifier.smtp_port == 587
        assert notifier.from_email == "test@example.com"
    
    @pytest.mark.asyncio
    async def test_email_formatting(self):
        """Test email message formatting"""
        notifier = EmailNotifier(
            smtp_server="smtp.gmail.com",
            smtp_port=587,
            username="test@example.com",
            password="test_password",
            from_email="test@example.com",
            to_emails=["recipient@example.com"]
        )
        
        message = {
            "type": "pipeline_completed",
            "pipeline_id": "test_pipeline",
            "pipeline_name": "Test Pipeline"
        }
        
        subject = notifier._get_email_subject(message)
        body = notifier._get_email_body(message)
        
        assert "Pipeline Completed" in subject
        assert "Test Pipeline" in body
        assert "html" in body.lower()


if __name__ == "__main__":
    # Run tests
    pytest.main([__file__, "-v"])
