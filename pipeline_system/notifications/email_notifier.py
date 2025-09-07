"""
Email notification system for pipeline updates
"""

import smtplib
import asyncio
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any, List, Optional
from datetime import datetime
import logging

from .base_notifier import BaseNotifier


logger = logging.getLogger(__name__)


class EmailNotifier(BaseNotifier):
    """Email notification system for pipeline updates"""
    
    def __init__(
        self,
        smtp_server: str,
        smtp_port: int,
        username: str,
        password: str,
        from_email: str,
        to_emails: List[str],
        use_tls: bool = True
    ):
        self.smtp_server = smtp_server
        self.smtp_port = smtp_port
        self.username = username
        self.password = password
        self.from_email = from_email
        self.to_emails = to_emails
        self.use_tls = use_tls
    
    async def notify(self, message: Dict[str, Any]) -> None:
        """Send email notification"""
        try:
            # Format the email content
            subject = self._get_email_subject(message)
            body = self._get_email_body(message)
            
            # Create email message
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
            
            logger.info(f"Email notification sent for {message.get('type', 'unknown')} event")
            
        except Exception as e:
            logger.error(f"Failed to send email notification: {str(e)}")
    
    def _send_email_sync(self, msg: MIMEMultipart) -> None:
        """Send email synchronously (to be run in executor)"""
        try:
            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                if self.use_tls:
                    server.starttls()
                
                if self.username and self.password:
                    server.login(self.username, self.password)
                
                text = msg.as_string()
                server.sendmail(self.from_email, self.to_emails, text)
                
        except Exception as e:
            logger.error(f"SMTP error: {str(e)}")
            raise
    
    def _get_email_subject(self, message: Dict[str, Any]) -> str:
        """Generate email subject based on message type"""
        msg_type = message.get("type", "unknown")
        pipeline_name = message.get("pipeline_name", "Unknown Pipeline")
        
        if msg_type == "pipeline_started":
            return f"Pipeline Started: {pipeline_name}"
        elif msg_type == "pipeline_completed":
            return f"Pipeline Completed: {pipeline_name}"
        elif msg_type == "pipeline_failed":
            return f"Pipeline Failed: {pipeline_name}"
        elif msg_type == "stage_completed":
            stage_name = message.get("stage_name", "Unknown Stage")
            return f"Stage Completed: {stage_name} in {pipeline_name}"
        elif msg_type == "stage_failed":
            stage_name = message.get("stage_name", "Unknown Stage")
            return f"Stage Failed: {stage_name} in {pipeline_name}"
        else:
            return f"Pipeline Update: {pipeline_name}"
    
    def _get_email_body(self, message: Dict[str, Any]) -> str:
        """Generate HTML email body"""
        msg_type = message.get("type", "unknown")
        pipeline_name = message.get("pipeline_name", "Unknown Pipeline")
        pipeline_id = message.get("pipeline_id", "unknown")
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        html = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                .header {{ background-color: #f4f4f4; padding: 15px; border-radius: 5px; }}
                .content {{ margin: 20px 0; }}
                .error {{ color: #d32f2f; }}
                .success {{ color: #388e3c; }}
                .info {{ color: #1976d2; }}
                .details {{ background-color: #f9f9f9; padding: 10px; border-left: 4px solid #ccc; margin: 10px 0; }}
                pre {{ background-color: #f5f5f5; padding: 10px; border-radius: 3px; overflow-x: auto; }}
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
        
        if msg_type == "pipeline_started":
            stages_count = message.get("stages_count", 0)
            html += f"""
                <h3 class="info">Pipeline Started</h3>
                <p>The pipeline has been initiated and will execute {stages_count} stages.</p>
            """
        
        elif msg_type == "pipeline_completed":
            outputs = message.get("outputs", {})
            html += f"""
                <h3 class="success">Pipeline Completed Successfully</h3>
                <p>The pipeline has completed all stages successfully.</p>
            """
            if outputs:
                html += f"""
                <div class="details">
                    <h4>Final Outputs:</h4>
                    <pre>{self._format_outputs(outputs)}</pre>
                </div>
                """
        
        elif msg_type == "pipeline_failed":
            error = message.get("error", "Unknown error")
            html += f"""
                <h3 class="error">Pipeline Failed</h3>
                <p>The pipeline execution failed with the following error:</p>
                <div class="details">
                    <pre>{error}</pre>
                </div>
            """
        
        elif msg_type == "stage_completed":
            stage_name = message.get("stage_name", "Unknown Stage")
            outputs = message.get("outputs", {})
            html += f"""
                <h3 class="success">Stage Completed</h3>
                <p>Stage '{stage_name}' has completed successfully.</p>
            """
            if outputs:
                html += f"""
                <div class="details">
                    <h4>Stage Outputs:</h4>
                    <pre>{self._format_outputs(outputs)}</pre>
                </div>
                """
        
        elif msg_type == "stage_failed":
            stage_name = message.get("stage_name", "Unknown Stage")
            error = message.get("error", "Unknown error")
            html += f"""
                <h3 class="error">Stage Failed</h3>
                <p>Stage '{stage_name}' failed with the following error:</p>
                <div class="details">
                    <pre>{error}</pre>
                </div>
            """
        
        else:
            html += f"""
                <h3 class="info">Pipeline Update</h3>
                <p>Event type: {msg_type}</p>
            """
        
        html += """
            </div>
            
            <div class="details">
                <p><em>This is an automated notification from the Pipeline System.</em></p>
            </div>
        </body>
        </html>
        """
        
        return html
    
    def _format_outputs(self, outputs: Dict[str, Any]) -> str:
        """Format outputs for display in email"""
        import json
        try:
            return json.dumps(outputs, indent=2, default=str)
        except:
            return str(outputs)
