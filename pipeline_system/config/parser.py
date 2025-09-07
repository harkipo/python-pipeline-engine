"""
Configuration parser for pipeline JSON files
"""

import json
import logging
from typing import Dict, Any, Union
from pathlib import Path

from .schema import PipelineConfigSchema, TaskConfig, StageConfig
from ..core.pipeline import Pipeline, PipelineStage, ExecutionMode, TaskDependency

logger = logging.getLogger(__name__)


class ConfigParser:
    """Parser for pipeline configuration files"""
    
    @staticmethod
    def parse_file(file_path: Union[str, Path]) -> Pipeline:
        """
        Parse a pipeline configuration from a JSON file
        
        Args:
            file_path: Path to the JSON configuration file
            
        Returns:
            Pipeline object
        """
        file_path = Path(file_path)
        
        if not file_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {file_path}")
        
        with open(file_path, 'r', encoding='utf-8') as f:
            config_data = json.load(f)
        
        return ConfigParser.parse_dict(config_data)
    
    @staticmethod
    def parse_dict(config_data: Dict[str, Any]) -> Pipeline:
        """
        Parse a pipeline configuration from a dictionary
        
        Args:
            config_data: Configuration dictionary
            
        Returns:
            Pipeline object
        """
        try:
            # Validate configuration against schema
            schema = PipelineConfigSchema(**config_data)
            
            # Convert to Pipeline object
            stages = []
            for i, stage_config in enumerate(schema.stages):
                stage = ConfigParser._parse_stage(stage_config, i)
                stages.append(stage)
            
            pipeline = Pipeline(
                name=schema.name,
                description=schema.description,
                stages=stages,
                global_timeout=schema.global_timeout,
                retry_count=schema.retry_count,
                retry_delay=schema.retry_delay
            )
            
            logger.info(f"Successfully parsed pipeline configuration: {pipeline.name}")
            return pipeline
            
        except Exception as e:
            logger.error(f"Failed to parse pipeline configuration: {str(e)}")
            raise ValueError(f"Invalid pipeline configuration: {str(e)}")
    
    @staticmethod
    def _parse_stage(stage_config: StageConfig, stage_index: int = 0) -> PipelineStage:
        """Parse a stage configuration"""
        # Convert tasks
        tasks = []
        for task_config in stage_config.tasks:
            task_dict = {
                "id": task_config.id,
                "name": task_config.name,
                "type": task_config.type.value,
                **task_config.config
            }
            tasks.append(task_dict)
        
        # Convert dependencies
        dependencies = []
        for dep_id in stage_config.dependencies:
            dependency = TaskDependency(task_id=dep_id)
            dependencies.append(dependency)
        
        # Generate stage ID if not provided
        stage_id = stage_config.id or f"stage_{stage_index}"
        
        return PipelineStage(
            stage_id=stage_id,
            name=stage_config.name,
            execution_mode=ExecutionMode(stage_config.execution_mode.value),
            tasks=tasks,
            dependencies=dependencies,
            timeout=stage_config.timeout
        )
    
    @staticmethod
    def validate_config(config_data: Dict[str, Any]) -> bool:
        """
        Validate a configuration without creating Pipeline object
        
        Args:
            config_data: Configuration dictionary
            
        Returns:
            True if valid, False otherwise
        """
        try:
            PipelineConfigSchema(**config_data)
            return True
        except Exception as e:
            logger.error(f"Configuration validation failed: {str(e)}")
            return False
    
    @staticmethod
    def create_example_config() -> Dict[str, Any]:
        """
        Create an example configuration
        
        Returns:
            Example configuration dictionary
        """
        from .schema import PIPELINE_EXAMPLE
        return PIPELINE_EXAMPLE.copy()
    
    @staticmethod
    def save_config(pipeline: Pipeline, file_path: Union[str, Path]) -> None:
        """
        Save a pipeline configuration to a JSON file
        
        Args:
            pipeline: Pipeline object to save
            file_path: Path where to save the configuration
        """
        file_path = Path(file_path)
        
        # Convert Pipeline to dictionary
        config_data = {
            "name": pipeline.name,
            "description": pipeline.description,
            "stages": [],
            "global_timeout": pipeline.global_timeout,
            "retry_count": pipeline.retry_count,
            "retry_delay": pipeline.retry_delay
        }
        
        for stage in pipeline.stages:
            stage_data = {
                "id": stage.stage_id,
                "name": stage.name,
                "execution_mode": stage.execution_mode.value,
                "tasks": stage.tasks,
                "dependencies": [dep.task_id for dep in stage.dependencies],
                "timeout": stage.timeout
            }
            config_data["stages"].append(stage_data)
        
        # Save to file
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(config_data, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Pipeline configuration saved to: {file_path}")
