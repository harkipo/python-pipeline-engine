"""
Python code execution task
"""

import asyncio
import sys
import traceback
from typing import Dict, Any, List
from io import StringIO
from contextlib import redirect_stdout, redirect_stderr

from .base import BaseTask, TaskType, TaskResult, TaskStatus


class PythonTask(BaseTask):
    """Task that executes Python code"""
    
    def __init__(self, task_id: str, name: str, config: Dict[str, Any]):
        super().__init__(task_id, name, config)
        self.code = config.get("code", "")
        self.inputs = config.get("inputs", [])
        self.output_key = config.get("output_key", "result")
    
    @property
    def task_type(self) -> TaskType:
        return TaskType.PYTHON
    
    def validate_config(self) -> bool:
        """Validate Python task configuration"""
        if not self.code:
            return False
        return True
    
    def get_required_inputs(self) -> List[str]:
        """Get required input keys for this task"""
        return self.inputs
    
    async def execute(self, context: Dict[str, Any]) -> TaskResult:
        """Execute Python code with the given context"""
        try:
            # Prepare the execution environment
            exec_globals = {
                '__builtins__': __builtins__,
                'context': context,
                'asyncio': asyncio,
                'sys': sys,
            }
            
            # Add context variables to global namespace
            for key, value in context.items():
                exec_globals[key] = value
            
            # Capture stdout and stderr
            stdout_capture = StringIO()
            stderr_capture = StringIO()
            
            with redirect_stdout(stdout_capture), redirect_stderr(stderr_capture):
                # Execute the code
                exec(self.code, exec_globals)
            
            # Get the result
            result = exec_globals.get(self.output_key)
            
            # Prepare output
            output = {
                self.output_key: result,
                "stdout": stdout_capture.getvalue(),
                "stderr": stderr_capture.getvalue()
            }
            
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.COMPLETED,
                output=output
            )
            
        except Exception as e:
            error_msg = f"Python execution error: {str(e)}\n{traceback.format_exc()}"
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.FAILED,
                error=error_msg
            )
