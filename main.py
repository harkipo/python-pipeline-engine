"""
Main application entry point for the Pipeline System
"""

import asyncio
import argparse
import logging
import sys
from pathlib import Path
from typing import Optional

from pipeline_system.core.executor import PipelineExecutor
from pipeline_system.config.parser import ConfigParser
from pipeline_system.notifications.email_notifier import EmailNotifier


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('pipeline_system.log')
    ]
)

logger = logging.getLogger(__name__)


async def main():
    """Main application function"""
    parser = argparse.ArgumentParser(description='Pipeline System - Execute configurable task pipelines')
    
    parser.add_argument(
        'config_file',
        help='Path to the pipeline configuration JSON file'
    )
    
    parser.add_argument(
        '--email-smtp',
        help='SMTP server for email notifications (e.g., smtp.gmail.com)'
    )
    
    parser.add_argument(
        '--email-port',
        type=int,
        default=587,
        help='SMTP port (default: 587)'
    )
    
    parser.add_argument(
        '--email-user',
        help='SMTP username for email notifications'
    )
    
    parser.add_argument(
        '--email-password',
        help='SMTP password for email notifications'
    )
    
    parser.add_argument(
        '--email-from',
        help='From email address for notifications'
    )
    
    parser.add_argument(
        '--email-to',
        nargs='+',
        help='Recipient email addresses for notifications'
    )
    
    parser.add_argument(
        '--no-email',
        action='store_true',
        help='Disable email notifications'
    )
    
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Validate configuration file
    config_path = Path(args.config_file)
    if not config_path.exists():
        logger.error(f"Configuration file not found: {config_path}")
        sys.exit(1)
    
    try:
        # Parse pipeline configuration
        logger.info(f"Loading pipeline configuration from: {config_path}")
        pipeline = ConfigParser.parse_file(config_path)
        logger.info(f"Pipeline loaded: {pipeline.name}")
        
        # Setup email notifier if configured
        notifier = None
        if not args.no_email and args.email_smtp and args.email_user and args.email_from and args.email_to:
            try:
                notifier = EmailNotifier(
                    smtp_server=args.email_smtp,
                    smtp_port=args.email_port,
                    username=args.email_user,
                    password=args.email_password,
                    from_email=args.email_from,
                    to_emails=args.email_to
                )
                logger.info("Email notifications enabled")
            except Exception as e:
                logger.warning(f"Failed to setup email notifications: {e}")
                notifier = None
        else:
            logger.info("Email notifications disabled")
        
        # Create pipeline executor
        executor = PipelineExecutor(notifier=notifier)
        
        # Execute pipeline
        logger.info(f"Starting pipeline execution: {pipeline.name}")
        try:
            result = await executor.execute_pipeline_with_retry(pipeline)
            
            logger.info("Pipeline execution completed successfully!")
            logger.info(f"Final outputs: {result.get('stage_outputs', {})}")
            
            # Print summary
            print("\n" + "="*50)
            print("PIPELINE EXECUTION SUMMARY")
            print("="*50)
            print(f"Pipeline: {pipeline.name}")
            print(f"Status: {result['status']}")
            print(f"Stages completed: {len(result.get('stage_outputs', {}))}")
            print("="*50)
            
        except Exception as e:
            logger.error(f"Pipeline execution failed: {e}")
            print(f"\nPipeline execution failed: {e}")
            sys.exit(1)
    
    except Exception as e:
        logger.error(f"Application error: {e}")
        print(f"Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
