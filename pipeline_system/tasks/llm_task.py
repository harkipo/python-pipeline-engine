"""
LLM (Large Language Model) task implementation
"""

import asyncio
import json
from typing import Dict, Any, List, Optional
import aiohttp

from .base import BaseTask, TaskType, TaskResult, TaskStatus


class LLMTask(BaseTask):
    """Task that calls LLM APIs"""
    
    def __init__(self, task_id: str, name: str, config: Dict[str, Any]):
        super().__init__(task_id, name, config)
        self.provider = config.get("provider", "openai")  # openai, anthropic, mock
        self.model = config.get("model", "gpt-3.5-turbo")
        self.prompt = config.get("prompt", "")
        self.system_prompt = config.get("system_prompt", "")
        self.max_tokens = config.get("max_tokens", 1000)
        self.temperature = config.get("temperature", 0.7)
        self.api_key = config.get("api_key", "")
        self.base_url = config.get("base_url", "")
        self.inputs = config.get("inputs", [])
        self.output_key = config.get("output_key", "response")
        self.timeout = config.get("timeout", 60)
    
    @property
    def task_type(self) -> TaskType:
        return TaskType.LLM
    
    def validate_config(self) -> bool:
        """Validate LLM task configuration"""
        if not self.prompt:
            return False
        if self.provider not in ["openai", "anthropic", "mock"]:
            return False
        return True
    
    def get_required_inputs(self) -> List[str]:
        """Get required input keys for this task"""
        return self.inputs
    
    def _prepare_prompt(self, context: Dict[str, Any]) -> str:
        """Prepare prompt by substituting context variables"""
        prompt = self.prompt
        
        # Simple template substitution
        for key, value in context.items():
            placeholder = f"{{{key}}}"
            if placeholder in prompt:
                prompt = prompt.replace(placeholder, str(value))
        
        return prompt
    
    def _prepare_system_prompt(self, context: Dict[str, Any]) -> str:
        """Prepare system prompt by substituting context variables"""
        system_prompt = self.system_prompt
        
        # Simple template substitution
        for key, value in context.items():
            placeholder = f"{{{key}}}"
            if placeholder in system_prompt:
                system_prompt = system_prompt.replace(placeholder, str(value))
        
        return system_prompt
    
    async def _call_openai_api(self, prompt: str, system_prompt: str) -> Dict[str, Any]:
        """Call OpenAI-compatible API"""
        url = f"{self.base_url}/v1/chat/completions" if self.base_url else "https://api.openai.com/v1/chat/completions"
        
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json"
        }
        
        messages = []
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": prompt})
        
        data = {
            "model": self.model,
            "messages": messages,
            "max_tokens": self.max_tokens,
            "temperature": self.temperature
        }
        
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.timeout)) as session:
            async with session.post(url, headers=headers, json=data) as response:
                if response.status == 200:
                    return await response.json()
                else:
                    error_text = await response.text()
                    raise Exception(f"OpenAI API error {response.status}: {error_text}")
    
    async def _call_mock_llm(self, prompt: str, system_prompt: str) -> Dict[str, Any]:
        """Mock LLM for testing purposes"""
        # Simulate API delay
        await asyncio.sleep(1)
        
        # Generate a mock response based on the prompt
        mock_response = f"Mock LLM response for: {prompt[:100]}..."
        
        return {
            "choices": [
                {
                    "message": {
                        "content": mock_response,
                        "role": "assistant"
                    },
                    "finish_reason": "stop"
                }
            ],
            "usage": {
                "prompt_tokens": len(prompt.split()),
                "completion_tokens": len(mock_response.split()),
                "total_tokens": len(prompt.split()) + len(mock_response.split())
            }
        }
    
    async def execute(self, context: Dict[str, Any]) -> TaskResult:
        """Execute LLM call with the given context"""
        try:
            # Prepare prompts
            prompt = self._prepare_prompt(context)
            system_prompt = self._prepare_system_prompt(context)
            
            # Call appropriate LLM provider
            if self.provider == "mock":
                response_data = await self._call_mock_llm(prompt, system_prompt)
            else:
                response_data = await self._call_openai_api(prompt, system_prompt)
            
            # Extract response content
            if "choices" in response_data and len(response_data["choices"]) > 0:
                content = response_data["choices"][0]["message"]["content"]
            else:
                content = "No response content received"
            
            # Prepare output
            output = {
                self.output_key: content,
                "raw_response": response_data,
                "usage": response_data.get("usage", {}),
                "model": self.model,
                "provider": self.provider
            }
            
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.COMPLETED,
                output=output
            )
            
        except asyncio.TimeoutError:
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.TIMEOUT,
                error=f"LLM request timed out after {self.timeout} seconds"
            )
        except Exception as e:
            return TaskResult(
                task_id=self.task_id,
                status=TaskStatus.FAILED,
                error=f"LLM request error: {str(e)}"
            )
