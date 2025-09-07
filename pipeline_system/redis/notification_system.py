"""
Redis-based notification system for pipeline events
"""

import asyncio
import json
import logging
from typing import Dict, Any, List, Optional, Callable
from datetime import datetime

from .redis_client import RedisClient
from .task_queue import TaskQueueManager

logger = logging.getLogger(__name__)


class RedisNotificationSystem:
    """Redis-based notification system using pub/sub"""
    
    def __init__(
        self,
        redis_client: RedisClient,
        queue_manager: Optional[TaskQueueManager] = None
    ):
        self.redis = redis_client
        self.queue_manager = queue_manager
        self.subscribers: Dict[str, List[Callable]] = {}
        self.pubsub = None
        self.running = False
        self.notification_channels = {
            "pipeline_events": "pipeline:events",
            "task_events": "task:events",
            "system_events": "system:events",
            "worker_events": "worker:events"
        }
    
    async def start(self) -> None:
        """Start the notification system"""
        try:
            self.pubsub = await self.redis.subscribe(*self.notification_channels.values())
            self.running = True
            
            # Start listening for messages
            asyncio.create_task(self._listen_for_messages())
            
            logger.info("Redis notification system started")
            
        except Exception as e:
            logger.error(f"Failed to start notification system: {e}")
            raise
    
    async def stop(self) -> None:
        """Stop the notification system"""
        self.running = False
        if self.pubsub:
            await self.pubsub.unsubscribe(*self.notification_channels.values())
            await self.pubsub.close()
        
        logger.info("Redis notification system stopped")
    
    async def _listen_for_messages(self) -> None:
        """Listen for Redis pub/sub messages"""
        try:
            async for message in self.pubsub.listen():
                if not self.running:
                    break
                
                if message["type"] == "message":
                    await self._handle_message(message)
                    
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Error listening for messages: {e}")
    
    async def _handle_message(self, message: Dict[str, Any]) -> None:
        """Handle incoming pub/sub message"""
        try:
            channel = message["channel"]
            data = json.loads(message["data"])
            
            # Find subscribers for this channel
            for channel_name, subscribers in self.subscribers.items():
                if channel in self.notification_channels.values():
                    for subscriber in subscribers:
                        try:
                            await subscriber(data)
                        except Exception as e:
                            logger.error(f"Error in notification subscriber: {e}")
                            
        except Exception as e:
            logger.error(f"Error handling message: {e}")
    
    def subscribe(self, event_type: str, callback: Callable) -> None:
        """Subscribe to notification events"""
        if event_type not in self.subscribers:
            self.subscribers[event_type] = []
        
        self.subscribers[event_type].append(callback)
        logger.info(f"Subscribed to {event_type} notifications")
    
    def unsubscribe(self, event_type: str, callback: Callable) -> None:
        """Unsubscribe from notification events"""
        if event_type in self.subscribers:
            try:
                self.subscribers[event_type].remove(callback)
                logger.info(f"Unsubscribed from {event_type} notifications")
            except ValueError:
                pass
    
    async def publish_pipeline_event(
        self,
        event_type: str,
        pipeline_id: str,
        data: Dict[str, Any]
    ) -> None:
        """Publish pipeline event"""
        try:
            event_data = {
                "event_type": event_type,
                "pipeline_id": pipeline_id,
                "timestamp": datetime.now().isoformat(),
                "data": data
            }
            
            channel = self.notification_channels["pipeline_events"]
            await self.redis.publish(channel, event_data)
            
            logger.debug(f"Published pipeline event: {event_type} for {pipeline_id}")
            
        except Exception as e:
            logger.error(f"Failed to publish pipeline event: {e}")
    
    async def publish_task_event(
        self,
        event_type: str,
        task_id: str,
        pipeline_id: Optional[str] = None,
        data: Dict[str, Any] = None
    ) -> None:
        """Publish task event"""
        try:
            event_data = {
                "event_type": event_type,
                "task_id": task_id,
                "pipeline_id": pipeline_id,
                "timestamp": datetime.now().isoformat(),
                "data": data or {}
            }
            
            channel = self.notification_channels["task_events"]
            await self.redis.publish(channel, event_data)
            
            logger.debug(f"Published task event: {event_type} for {task_id}")
            
        except Exception as e:
            logger.error(f"Failed to publish task event: {e}")
    
    async def publish_system_event(
        self,
        event_type: str,
        data: Dict[str, Any]
    ) -> None:
        """Publish system event"""
        try:
            event_data = {
                "event_type": event_type,
                "timestamp": datetime.now().isoformat(),
                "data": data
            }
            
            channel = self.notification_channels["system_events"]
            await self.redis.publish(channel, event_data)
            
            logger.debug(f"Published system event: {event_type}")
            
        except Exception as e:
            logger.error(f"Failed to publish system event: {e}")
    
    async def publish_worker_event(
        self,
        event_type: str,
        worker_id: str,
        data: Dict[str, Any] = None
    ) -> None:
        """Publish worker event"""
        try:
            event_data = {
                "event_type": event_type,
                "worker_id": worker_id,
                "timestamp": datetime.now().isoformat(),
                "data": data or {}
            }
            
            channel = self.notification_channels["worker_events"]
            await self.redis.publish(channel, event_data)
            
            logger.debug(f"Published worker event: {event_type} for {worker_id}")
            
        except Exception as e:
            logger.error(f"Failed to publish worker event: {e}")


class RedisEmailNotifier:
    """Redis-based email notification system"""
    
    def __init__(
        self,
        notification_system: RedisNotificationSystem,
        smtp_server: str,
        smtp_port: int,
        username: str,
        password: str,
        from_email: str,
        to_emails: List[str],
        use_tls: bool = True
    ):
        self.notification_system = notification_system
        self.smtp_server = smtp_server
        self.smtp_port = smtp_port
        self.username = username
        self.password = password
        self.from_email = from_email
        self.to_emails = to_emails
        self.use_tls = use_tls
        
        # Subscribe to pipeline events
        self.notification_system.subscribe("pipeline_events", self._handle_pipeline_event)
        self.notification_system.subscribe("task_events", self._handle_task_event)
        self.notification_system.subscribe("system_events", self._handle_system_event)
    
    async def _handle_pipeline_event(self, event_data: Dict[str, Any]) -> None:
        """Handle pipeline events"""
        try:
            event_type = event_data.get("event_type")
            pipeline_id = event_data.get("pipeline_id")
            data = event_data.get("data", {})
            
            if event_type in ["pipeline_started", "pipeline_completed", "pipeline_failed"]:
                await self._send_pipeline_notification(event_type, pipeline_id, data)
                
        except Exception as e:
            logger.error(f"Error handling pipeline event: {e}")
    
    async def _handle_task_event(self, event_data: Dict[str, Any]) -> None:
        """Handle task events"""
        try:
            event_type = event_data.get("event_type")
            task_id = event_data.get("task_id")
            pipeline_id = event_data.get("pipeline_id")
            data = event_data.get("data", {})
            
            if event_type in ["task_completed", "task_failed"]:
                await self._send_task_notification(event_type, task_id, pipeline_id, data)
                
        except Exception as e:
            logger.error(f"Error handling task event: {e}")
    
    async def _handle_system_event(self, event_data: Dict[str, Any]) -> None:
        """Handle system events"""
        try:
            event_type = event_data.get("event_type")
            data = event_data.get("data", {})
            
            if event_type in ["system_alert", "system_error"]:
                await self._send_system_notification(event_type, data)
                
        except Exception as e:
            logger.error(f"Error handling system event: {e}")
    
    async def _send_pipeline_notification(
        self,
        event_type: str,
        pipeline_id: str,
        data: Dict[str, Any]
    ) -> None:
        """Send pipeline notification email"""
        try:
            subject = self._get_pipeline_subject(event_type, data.get("pipeline_name", "Unknown"))
            body = self._get_pipeline_body(event_type, pipeline_id, data)
            
            await self._send_email(subject, body)
            
        except Exception as e:
            logger.error(f"Failed to send pipeline notification: {e}")
    
    async def _send_task_notification(
        self,
        event_type: str,
        task_id: str,
        pipeline_id: Optional[str],
        data: Dict[str, Any]
    ) -> None:
        """Send task notification email"""
        try:
            subject = self._get_task_subject(event_type, task_id)
            body = self._get_task_body(event_type, task_id, pipeline_id, data)
            
            await self._send_email(subject, body)
            
        except Exception as e:
            logger.error(f"Failed to send task notification: {e}")
    
    async def _send_system_notification(
        self,
        event_type: str,
        data: Dict[str, Any]
    ) -> None:
        """Send system notification email"""
        try:
            subject = self._get_system_subject(event_type)
            body = self._get_system_body(event_type, data)
            
            await self._send_email(subject, body)
            
        except Exception as e:
            logger.error(f"Failed to send system notification: {e}")
    
    async def _send_email(self, subject: str, body: str) -> None:
        """Send email notification"""
        try:
            import smtplib
            from email.mime.text import MIMEText
            from email.mime.multipart import MIMEMultipart
            
            msg = MIMEMultipart()
            msg['From'] = self.from_email
            msg['To'] = ', '.join(self.to_emails)
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'html'))
            
            # Send email in a thread to avoid blocking
            await asyncio.get_event_loop().run_in_executor(
                None, 
                self._send_email_sync, 
                msg
            )
            
            logger.info(f"Email notification sent: {subject}")
            
        except Exception as e:
            logger.error(f"Failed to send email: {e}")
    
    def _send_email_sync(self, msg) -> None:
        """Send email synchronously"""
        try:
            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                if self.use_tls:
                    server.starttls()
                
                if self.username and self.password:
                    server.login(self.username, self.password)
                
                text = msg.as_string()
                server.sendmail(self.from_email, self.to_emails, text)
                
        except Exception as e:
            logger.error(f"SMTP error: {e}")
            raise
    
    def _get_pipeline_subject(self, event_type: str, pipeline_name: str) -> str:
        """Get pipeline email subject"""
        if event_type == "pipeline_started":
            return f"Pipeline Started: {pipeline_name}"
        elif event_type == "pipeline_completed":
            return f"Pipeline Completed: {pipeline_name}"
        elif event_type == "pipeline_failed":
            return f"Pipeline Failed: {pipeline_name}"
        else:
            return f"Pipeline Update: {pipeline_name}"
    
    def _get_task_subject(self, event_type: str, task_id: str) -> str:
        """Get task email subject"""
        if event_type == "task_completed":
            return f"Task Completed: {task_id}"
        elif event_type == "task_failed":
            return f"Task Failed: {task_id}"
        else:
            return f"Task Update: {task_id}"
    
    def _get_system_subject(self, event_type: str) -> str:
        """Get system email subject"""
        if event_type == "system_alert":
            return "System Alert: Pipeline System"
        elif event_type == "system_error":
            return "System Error: Pipeline System"
        else:
            return "System Update: Pipeline System"
    
    def _get_pipeline_body(self, event_type: str, pipeline_id: str, data: Dict[str, Any]) -> str:
        """Get pipeline email body"""
        pipeline_name = data.get("pipeline_name", "Unknown Pipeline")
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        html = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                .header {{ background-color: #f4f4f4; padding: 15px; border-radius: 5px; }}
                .content {{ margin: 20px 0; }}
                .success {{ color: #388e3c; }}
                .error {{ color: #d32f2f; }}
                .info {{ color: #1976d2; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h2>Pipeline System Notification</h2>
                <p><strong>Time:</strong> {timestamp}</p>
                <p><strong>Pipeline:</strong> {pipeline_name}</p>
                <p><strong>Pipeline ID:</strong> {pipeline_id}</p>
            </div>
            
            <div class="content">
        """
        
        if event_type == "pipeline_started":
            stages_count = data.get("stages_count", 0)
            html += f"""
                <h3 class="info">Pipeline Started</h3>
                <p>The pipeline has been initiated and will execute {stages_count} stages.</p>
            """
        elif event_type == "pipeline_completed":
            html += f"""
                <h3 class="success">Pipeline Completed Successfully</h3>
                <p>The pipeline has completed all stages successfully.</p>
            """
        elif event_type == "pipeline_failed":
            error = data.get("error", "Unknown error")
            html += f"""
                <h3 class="error">Pipeline Failed</h3>
                <p>The pipeline execution failed with the following error:</p>
                <p><strong>Error:</strong> {error}</p>
            """
        
        html += """
            </div>
            
            <div class="header">
                <p><em>This is an automated notification from the Pipeline System.</em></p>
            </div>
        </body>
        </html>
        """
        
        return html
    
    def _get_task_body(self, event_type: str, task_id: str, pipeline_id: Optional[str], data: Dict[str, Any]) -> str:
        """Get task email body"""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        html = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                .header {{ background-color: #f4f4f4; padding: 15px; border-radius: 5px; }}
                .content {{ margin: 20px 0; }}
                .success {{ color: #388e3c; }}
                .error {{ color: #d32f2f; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h2>Task Notification</h2>
                <p><strong>Time:</strong> {timestamp}</p>
                <p><strong>Task ID:</strong> {task_id}</p>
                {f'<p><strong>Pipeline ID:</strong> {pipeline_id}</p>' if pipeline_id else ''}
            </div>
            
            <div class="content">
        """
        
        if event_type == "task_completed":
            html += f"""
                <h3 class="success">Task Completed</h3>
                <p>Task {task_id} has completed successfully.</p>
            """
        elif event_type == "task_failed":
            error = data.get("error", "Unknown error")
            html += f"""
                <h3 class="error">Task Failed</h3>
                <p>Task {task_id} failed with the following error:</p>
                <p><strong>Error:</strong> {error}</p>
            """
        
        html += """
            </div>
            
            <div class="header">
                <p><em>This is an automated notification from the Pipeline System.</em></p>
            </div>
        </body>
        </html>
        """
        
        return html
    
    def _get_system_body(self, event_type: str, data: Dict[str, Any]) -> str:
        """Get system email body"""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        html = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                .header {{ background-color: #f4f4f4; padding: 15px; border-radius: 5px; }}
                .content {{ margin: 20px 0; }}
                .alert {{ color: #ff9800; }}
                .error {{ color: #d32f2f; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h2>System Notification</h2>
                <p><strong>Time:</strong> {timestamp}</p>
            </div>
            
            <div class="content">
        """
        
        if event_type == "system_alert":
            message = data.get("message", "System alert")
            html += f"""
                <h3 class="alert">System Alert</h3>
                <p>{message}</p>
            """
        elif event_type == "system_error":
            error = data.get("error", "Unknown error")
            html += f"""
                <h3 class="error">System Error</h3>
                <p>The system encountered an error:</p>
                <p><strong>Error:</strong> {error}</p>
            """
        
        html += """
            </div>
            
            <div class="header">
                <p><em>This is an automated notification from the Pipeline System.</em></p>
            </div>
        </body>
        </html>
        """
        
        return html
