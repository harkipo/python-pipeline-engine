"""
External API task implementation
"""

import aiohttp
import asyncio
from typing import Dict, Any, List, Optional
from urllib.parse import urljoin
import json

from .base import BaseTask, TaskType, TaskResult, TaskStatus


class APITask(BaseTask):
    """Task that makes external API calls"""
    
    def __init__(self, task_id: str, name: str, config: Dict[str, Any]):
        super().__init__(task_id, name, config)
        self.url = config.get("url", "")
        self.method = config.get("method", "GET").upper()
        self.headers = config.get("headers", {})
        self.params = config.get("params", {})
        self.data = config.get("data", {})
        self.json_data = config.get("json", None)
        self.timeout = config.get("timeout", 30)
        self.inputs = config.get("inputs", [])
        self.output_key = config.get("output_key", "response")
        self.response_format = config.get("response_format", "json")  # json, text, binary
    
    @property
    def task_type(self) -> TaskType:
        return TaskType.API
    
    def validate_config(self) -> bool:
        """Validate API task configuration"""
        if not self.url:
            return False
        if self.method not in ["GET", "POST", "PUT", "DELETE", "PATCH"]:
            return False
        return True
    
    def get_required_inputs(self) -> List[str]:
        """Get required input keys for this task"""
        return self.inputs
    
    def _prepare_request_data(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Prepare request data by substituting context variables"""
        prepared_data = {}
        
        # Process params
        for key, value in self.params.items():
            if isinstance(value, str) and value.startswith("{{") and value.endswith("}}"):
                var_name = value[2:-2].strip()
                prepared_data[key] = context.get(var_name, value)
            else:
                prepared_data[key] = value
        
        return prepared_data
    
    def _prepare_headers(self, context: Dict[str, Any]) -> Dict[str, str]:
        """Prepare headers by substituting context variables"""
        prepared_headers = {}
        
        for key, value in self.headers.items():
            if isinstance(value, str) and value.startswith("{{") and value.endswith("}}"):
                var_name = value[2:-2].strip()
                prepared_headers[key] = str(context.get(var_name, value))
            else:
                prepared_headers[key] = str(value)
        
        return prepared_headers
    
    def _prepare_url(self, context: Dict[str, Any]) -> str:
        """Prepare URL by substituting context variables"""
        url = self.url
        
        # Simple template substitution for URL
        for key, value in context.items():
            placeholder = f"{{{key}}}"
            if placeholder in url:
                url = url.replace(placeholder, str(value))
        
        return url
    
    async def execute(self, context: Dict[str, Any]) -> TaskResult:
        """Execute API call with the given context"""
        try:
            # Prepare request components
            url = self._prepare_url(context)
            headers = self._prepare_headers(context)
            params = self._prepare_request_data(context)
            
            # Prepare request data/body
            request_data = None
            json_data = None
            
            if self.json_data:
                # Substitute variables in JSON data
                json_str = json.dumps(self.json_data)
                for key, value in context.items():
                    placeholder = f"{{{key}}}"
                    if placeholder in json_str:
                        json_str = json_str.replace(placeholder, json.dumps(value))
                json_data = json.loads(json_str)
            elif self.data:
                # Substitute variables in form data
                request_data = {}
                for key, value in self.data.items():
                    if isinstance(value, str) and value.startswith("{{") and value.endswith("}}"):
                        var_name = value[2:-2].strip()
                        request_data[key] = context.get(var_name, value)
                    else:
                        request_data[key] = value
            
            # Make the API call
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.timeout)) as session:
                async with session.request(
                    method=self.method,
                    url=url,
                    headers=headers,
                    params=params,
                    data=request_data,
                    json=json_data
                ) as response:
                    
                    # Process response based on format
                    if self.response_format == "json":
                        try:
                            response_data = await response.json()
                        except:
                            response_data = {"error": "Failed to parse JSON response"}
                    elif self.response_format == "text":
                        response_data = await response.text()
                    else:  # binary
                        response_data = await response.read()
                    
                    # Prepare output
                    output = {
                        self.output_key: response_data,
                        "status_code": response.status,
                        "headers": dict(response.headers),
                        "url": str(response.url)
                    }
                    
                    # Check if request was successful
                    if response.status >= 400:
                        return TaskResult(
                            task_id=self.task_id,
                            status=TaskStatus.FAILED,
                            output=output,
                            error=f"API request failed with status {response.status}"
                        )
                    
                    return TaskResult(
                        task_id=self.task_id,
                        status=TaskStatus.COMPLETED,
                        output=output
                    )
                    
        except asyncio.TimeoutError:
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.TIMEOUT,
                error=f"API request timed out after {self.timeout} seconds"
            )
        except Exception as e:
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.FAILED,
                error=f"API request error: {str(e)}"
            )
