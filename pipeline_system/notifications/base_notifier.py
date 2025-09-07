"""
Base notification interface
"""

from abc import ABC, abstractmethod
from typing import Dict, Any


class BaseNotifier(ABC):
    """Base class for pipeline notifications"""
    
    @abstractmethod
    async def notify(self, message: Dict[str, Any]) -> None:
        """
        Send a notification message
        
        Args:
            message: Notification message containing pipeline update information
        """
        pass
    
    def _format_message(self, message: Dict[str, Any]) -> str:
        """Format notification message for display"""
        msg_type = message.get("type", "unknown")
        pipeline_name = message.get("pipeline_name", "Unknown Pipeline")
        pipeline_id = message.get("pipeline_id", "unknown")
        
        if msg_type == "pipeline_started":
            stages_count = message.get("stages_count", 0)
            return f"Pipeline '{pipeline_name}' started with {stages_count} stages"
        
        elif msg_type == "pipeline_completed":
            return f"Pipeline '{pipeline_name}' completed successfully"
        
        elif msg_type == "pipeline_failed":
            error = message.get("error", "Unknown error")
            return f"Pipeline '{pipeline_name}' failed: {error}"
        
        elif msg_type == "stage_completed":
            stage_name = message.get("stage_name", "Unknown Stage")
            return f"Stage '{stage_name}' in pipeline '{pipeline_name}' completed"
        
        elif msg_type == "stage_failed":
            stage_name = message.get("stage_name", "Unknown Stage")
            error = message.get("error", "Unknown error")
            return f"Stage '{stage_name}' in pipeline '{pipeline_name}' failed: {error}"
        
        else:
            return f"Pipeline '{pipeline_name}' update: {msg_type}"
