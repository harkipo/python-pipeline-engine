"""
Example script to run pipeline configurations
"""

import asyncio
import logging
from pathlib import Path

from pipeline_system.core.executor import PipelineExecutor
from pipeline_system.config.parser import ConfigParser


async def run_example_pipeline(config_file: str):
    """Run an example pipeline"""
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)
    
    try:
        # Load pipeline configuration
        pipeline = ConfigParser.parse_file(config_file)
        logger.info(f"Loaded pipeline: {pipeline.name}")
        
        # Create executor (without email notifications for demo)
        executor = PipelineExecutor()
        
        # Execute pipeline
        logger.info("Starting pipeline execution...")
        result = await executor.execute_pipeline(pipeline)
        
        logger.info("Pipeline completed successfully!")
        print("\n" + "="*60)
        print("PIPELINE EXECUTION RESULTS")
        print("="*60)
        print(f"Pipeline: {pipeline.name}")
        print(f"Status: {result['status']}")
        print(f"Stages completed: {len(result.get('stage_outputs', {}))}")
        
        # Print stage outputs
        for stage_id, outputs in result.get('stage_outputs', {}).items():
            print(f"\nStage {stage_id} outputs:")
            for key, value in outputs.items():
                if isinstance(value, str) and len(value) > 100:
                    print(f"  {key}: {value[:100]}...")
                else:
                    print(f"  {key}: {value}")
        
        print("="*60)
        
    except Exception as e:
        logger.error(f"Pipeline execution failed: {e}")
        raise


async def main():
    """Main function to run examples"""
    examples_dir = Path("examples")
    
    if not examples_dir.exists():
        print("Examples directory not found!")
        return
    
    # List available example configurations
    config_files = list(examples_dir.glob("*.json"))
    
    if not config_files:
        print("No example configuration files found!")
        return
    
    print("Available example pipelines:")
    for i, config_file in enumerate(config_files, 1):
        print(f"\nRunning example: {config_file.name}")
        await run_example_pipeline(config_file)
        print("="*60)


if __name__ == "__main__":
    asyncio.run(main())
