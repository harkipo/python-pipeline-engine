"""
Redis monitoring and metrics collection
"""

import asyncio
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta

from .redis_client import RedisClient
from .task_queue import TaskQueueManager
from .cache_manager import CacheManager

logger = logging.getLogger(__name__)


class RedisMonitor:
    """Monitor Redis performance and pipeline metrics"""
    
    def __init__(
        self,
        redis_client: RedisClient,
        queue_manager: TaskQueueManager,
        cache_manager: CacheManager
    ):
        self.redis = redis_client
        self.queue_manager = queue_manager
        self.cache_manager = cache_manager
        self.metrics_history: List[Dict[str, Any]] = []
        self.max_history = 1000  # Keep last 1000 metrics entries
    
    async def collect_metrics(self) -> Dict[str, Any]:
        """Collect current system metrics"""
        try:
            # Redis server metrics
            redis_info = await self.redis.info()
            
            # Queue metrics
            queue_stats = await self.queue_manager.get_queue_stats()
            
            # Cache metrics
            cache_stats = await self.cache_manager.get_cache_stats()
            
            # Calculate performance metrics
            metrics = {
                "timestamp": datetime.now().isoformat(),
                "redis": {
                    "connected_clients": redis_info.get("connected_clients", 0),
                    "used_memory": redis_info.get("used_memory", 0),
                    "used_memory_human": redis_info.get("used_memory_human", "0B"),
                    "total_commands_processed": redis_info.get("total_commands_processed", 0),
                    "instantaneous_ops_per_sec": redis_info.get("instantaneous_ops_per_sec", 0),
                    "keyspace_hits": redis_info.get("keyspace_hits", 0),
                    "keyspace_misses": redis_info.get("keyspace_misses", 0),
                    "uptime_in_seconds": redis_info.get("uptime_in_seconds", 0),
                    "redis_version": redis_info.get("redis_version", "unknown")
                },
                "queues": queue_stats,
                "cache": cache_stats,
                "performance": {
                    "hit_rate": self._calculate_hit_rate(redis_info),
                    "memory_usage_percent": self._calculate_memory_usage_percent(redis_info),
                    "ops_per_second": redis_info.get("instantaneous_ops_per_sec", 0)
                }
            }
            
            # Store in history
            self.metrics_history.append(metrics)
            if len(self.metrics_history) > self.max_history:
                self.metrics_history = self.metrics_history[-self.max_history:]
            
            return metrics
            
        except Exception as e:
            logger.error(f"Failed to collect metrics: {e}")
            return {}
    
    def _calculate_hit_rate(self, redis_info: Dict[str, Any]) -> float:
        """Calculate Redis hit rate percentage"""
        try:
            hits = redis_info.get("keyspace_hits", 0)
            misses = redis_info.get("keyspace_misses", 0)
            total = hits + misses
            
            if total == 0:
                return 0.0
            
            return (hits / total) * 100
        except:
            return 0.0
    
    def _calculate_memory_usage_percent(self, redis_info: Dict[str, Any]) -> float:
        """Calculate memory usage percentage"""
        try:
            used_memory = redis_info.get("used_memory", 0)
            max_memory = redis_info.get("maxmemory", 0)
            
            if max_memory == 0:
                return 0.0
            
            return (used_memory / max_memory) * 100
        except:
            return 0.0
    
    async def get_performance_summary(self, hours: int = 1) -> Dict[str, Any]:
        """Get performance summary for the last N hours"""
        try:
            cutoff_time = datetime.now() - timedelta(hours=hours)
            recent_metrics = [
                m for m in self.metrics_history
                if datetime.fromisoformat(m["timestamp"]) > cutoff_time
            ]
            
            if not recent_metrics:
                return {"error": "No metrics available for the specified time period"}
            
            # Calculate averages
            avg_ops_per_sec = sum(m["performance"]["ops_per_second"] for m in recent_metrics) / len(recent_metrics)
            avg_hit_rate = sum(m["performance"]["hit_rate"] for m in recent_metrics) / len(recent_metrics)
            avg_memory_usage = sum(m["performance"]["memory_usage_percent"] for m in recent_metrics) / len(recent_metrics)
            
            # Calculate queue throughput
            total_processed = sum(m["queues"].get("completed", 0) for m in recent_metrics)
            total_failed = sum(m["queues"].get("failed", 0) for m in recent_metrics)
            
            return {
                "time_period_hours": hours,
                "metrics_count": len(recent_metrics),
                "average_ops_per_second": round(avg_ops_per_sec, 2),
                "average_hit_rate_percent": round(avg_hit_rate, 2),
                "average_memory_usage_percent": round(avg_memory_usage, 2),
                "total_tasks_processed": total_processed,
                "total_tasks_failed": total_failed,
                "success_rate_percent": round((total_processed / (total_processed + total_failed)) * 100, 2) if (total_processed + total_failed) > 0 else 0,
                "current_queue_status": recent_metrics[-1]["queues"] if recent_metrics else {}
            }
            
        except Exception as e:
            logger.error(f"Failed to get performance summary: {e}")
            return {"error": str(e)}
    
    async def get_health_status(self) -> Dict[str, Any]:
        """Get system health status"""
        try:
            metrics = await self.collect_metrics()
            
            # Check Redis connection
            redis_healthy = await self.redis.redis.ping()
            
            # Check memory usage
            memory_usage_percent = metrics.get("performance", {}).get("memory_usage_percent", 0)
            memory_healthy = memory_usage_percent < 90  # Alert if over 90%
            
            # Check hit rate
            hit_rate = metrics.get("performance", {}).get("hit_rate", 0)
            hit_rate_healthy = hit_rate > 80  # Alert if below 80%
            
            # Check queue health
            queue_stats = metrics.get("queues", {})
            failed_tasks = queue_stats.get("failed", 0)
            completed_tasks = queue_stats.get("completed", 0)
            total_tasks = failed_tasks + completed_tasks
            queue_healthy = (failed_tasks / total_tasks) < 0.1 if total_tasks > 0 else True  # Alert if failure rate > 10%
            
            overall_healthy = redis_healthy and memory_healthy and hit_rate_healthy and queue_healthy
            
            return {
                "overall_healthy": overall_healthy,
                "redis_healthy": redis_healthy,
                "memory_healthy": memory_healthy,
                "hit_rate_healthy": hit_rate_healthy,
                "queue_healthy": queue_healthy,
                "details": {
                    "memory_usage_percent": memory_usage_percent,
                    "hit_rate_percent": hit_rate,
                    "failure_rate_percent": round((failed_tasks / total_tasks) * 100, 2) if total_tasks > 0 else 0,
                    "total_tasks": total_tasks
                },
                "alerts": self._generate_alerts(metrics)
            }
            
        except Exception as e:
            logger.error(f"Failed to get health status: {e}")
            return {
                "overall_healthy": False,
                "error": str(e)
            }
    
    def _generate_alerts(self, metrics: Dict[str, Any]) -> List[str]:
        """Generate alerts based on metrics"""
        alerts = []
        
        # Memory alerts
        memory_usage = metrics.get("performance", {}).get("memory_usage_percent", 0)
        if memory_usage > 90:
            alerts.append(f"High memory usage: {memory_usage:.1f}%")
        elif memory_usage > 80:
            alerts.append(f"Memory usage warning: {memory_usage:.1f}%")
        
        # Hit rate alerts
        hit_rate = metrics.get("performance", {}).get("hit_rate", 0)
        if hit_rate < 70:
            alerts.append(f"Low hit rate: {hit_rate:.1f}%")
        elif hit_rate < 80:
            alerts.append(f"Hit rate warning: {hit_rate:.1f}%")
        
        # Queue alerts
        queue_stats = metrics.get("queues", {})
        failed_tasks = queue_stats.get("failed", 0)
        completed_tasks = queue_stats.get("completed", 0)
        total_tasks = failed_tasks + completed_tasks
        
        if total_tasks > 0:
            failure_rate = (failed_tasks / total_tasks) * 100
            if failure_rate > 20:
                alerts.append(f"High failure rate: {failure_rate:.1f}%")
            elif failure_rate > 10:
                alerts.append(f"Failure rate warning: {failure_rate:.1f}%")
        
        # Processing queue alerts
        processing_tasks = queue_stats.get("processing", 0)
        if processing_tasks > 100:
            alerts.append(f"High processing queue: {processing_tasks} tasks")
        
        return alerts
    
    async def start_monitoring(self, interval_seconds: int = 60) -> None:
        """Start continuous monitoring"""
        logger.info(f"Starting Redis monitoring with {interval_seconds}s interval")
        
        while True:
            try:
                await self.collect_metrics()
                await asyncio.sleep(interval_seconds)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Monitoring error: {e}")
                await asyncio.sleep(interval_seconds)
    
    async def get_metrics_history(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Get recent metrics history"""
        return self.metrics_history[-limit:] if self.metrics_history else []
    
    async def export_metrics(self, format: str = "json") -> str:
        """Export metrics in specified format"""
        try:
            if format.lower() == "json":
                import json
                return json.dumps(self.metrics_history, indent=2)
            elif format.lower() == "csv":
                import csv
                import io
                
                if not self.metrics_history:
                    return ""
                
                output = io.StringIO()
                writer = csv.writer(output)
                
                # Write header
                first_metric = self.metrics_history[0]
                headers = ["timestamp"]
                self._flatten_dict(first_metric, headers, "")
                writer.writerow(headers)
                
                # Write data
                for metric in self.metrics_history:
                    row = [metric["timestamp"]]
                    self._flatten_dict(metric, row, "")
                    writer.writerow(row)
                
                return output.getvalue()
            else:
                raise ValueError(f"Unsupported format: {format}")
                
        except Exception as e:
            logger.error(f"Failed to export metrics: {e}")
            return ""
    
    def _flatten_dict(self, d: Dict[str, Any], result: List[str], prefix: str = "") -> None:
        """Flatten nested dictionary for CSV export"""
        for key, value in d.items():
            if key == "timestamp":
                continue
                
            new_key = f"{prefix}.{key}" if prefix else key
            
            if isinstance(value, dict):
                self._flatten_dict(value, result, new_key)
            else:
                result.append(str(value))
