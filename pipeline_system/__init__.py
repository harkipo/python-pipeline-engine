"""
Configurable Pipeline System

A high-performance Python system for executing configurable pipelines of tasks.
Supports Python code execution, external API calls, and LLM-based tasks.
"""

__version__ = "1.0.0"
__author__ = "Pipeline System"

from .core.pipeline import Pipeline
from .core.executor import PipelineExecutor
from .tasks.base import TaskType
from .tasks.python_task import PythonTask
from .tasks.api_task import APITask
from .tasks.llm_task import LLMTask
from .notifications.email_notifier import EmailNotifier
from .config.parser import ConfigParser

__all__ = [
    "Pipeline",
    "PipelineExecutor", 
    "TaskType",
    "PythonTask",
    "APITask",
    "LLMTask",
    "EmailNotifier",
    "ConfigParser"
]
