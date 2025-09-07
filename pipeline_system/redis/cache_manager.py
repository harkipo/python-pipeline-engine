"""
Redis-based caching system for task results and pipeline data
"""

import hashlib
import json
import logging
from typing import Any, Dict, List, Optional, Union
from datetime import datetime, timedelta

from .redis_client import RedisClient

logger = logging.getLogger(__name__)


class CacheManager:
    """Redis-based cache manager for pipeline data and task results"""
    
    def __init__(
        self,
        redis_client: RedisClient,
        default_ttl: int = 3600,  # 1 hour default TTL
        key_prefix: str = "pipeline_cache"
    ):
        self.redis = redis_client
        self.default_ttl = default_ttl
        self.key_prefix = key_prefix
    
    def _generate_cache_key(self, *parts: str) -> str:
        """Generate a cache key from parts"""
        key_parts = [self.key_prefix] + list(parts)
        return ":".join(key_parts)
    
    def _generate_hash_key(self, data: Any) -> str:
        """Generate a hash key for data"""
        if isinstance(data, (dict, list)):
            data_str = json.dumps(data, sort_keys=True)
        else:
            data_str = str(data)
        return hashlib.md5(data_str.encode()).hexdigest()
    
    # Task Result Caching
    async def cache_task_result(
        self,
        task_id: str,
        result: Any,
        ttl: Optional[int] = None
    ) -> bool:
        """Cache task result"""
        try:
            key = self._generate_cache_key("task_result", task_id)
            ttl = ttl or self.default_ttl
            
            cache_data = {
                "result": result,
                "cached_at": datetime.now().isoformat(),
                "ttl": ttl
            }
            
            success = await self.redis.set(key, cache_data, expire=ttl)
            if success:
                logger.debug(f"Cached result for task {task_id}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to cache task result for {task_id}: {e}")
            return False
    
    async def get_cached_task_result(self, task_id: str) -> Optional[Any]:
        """Get cached task result"""
        try:
            key = self._generate_cache_key("task_result", task_id)
            cache_data = await self.redis.get(key)
            
            if cache_data:
                logger.debug(f"Cache hit for task {task_id}")
                return cache_data.get("result")
            
            logger.debug(f"Cache miss for task {task_id}")
            return None
            
        except Exception as e:
            logger.error(f"Failed to get cached result for {task_id}: {e}")
            return None
    
    # Pipeline Context Caching
    async def cache_pipeline_context(
        self,
        pipeline_id: str,
        context: Dict[str, Any],
        ttl: Optional[int] = None
    ) -> bool:
        """Cache pipeline context"""
        try:
            key = self._generate_cache_key("pipeline_context", pipeline_id)
            ttl = ttl or self.default_ttl
            
            cache_data = {
                "context": context,
                "cached_at": datetime.now().isoformat(),
                "ttl": ttl
            }
            
            success = await self.redis.set(key, cache_data, expire=ttl)
            if success:
                logger.debug(f"Cached context for pipeline {pipeline_id}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to cache context for pipeline {pipeline_id}: {e}")
            return False
    
    async def get_cached_pipeline_context(self, pipeline_id: str) -> Optional[Dict[str, Any]]:
        """Get cached pipeline context"""
        try:
            key = self._generate_cache_key("pipeline_context", pipeline_id)
            cache_data = await self.redis.get(key)
            
            if cache_data:
                logger.debug(f"Cache hit for pipeline context {pipeline_id}")
                return cache_data.get("context")
            
            logger.debug(f"Cache miss for pipeline context {pipeline_id}")
            return None
            
        except Exception as e:
            logger.error(f"Failed to get cached context for pipeline {pipeline_id}: {e}")
            return None
    
    # API Response Caching
    async def cache_api_response(
        self,
        url: str,
        params: Dict[str, Any],
        response: Any,
        ttl: Optional[int] = None
    ) -> bool:
        """Cache API response"""
        try:
            # Generate cache key from URL and parameters
            cache_key_data = {"url": url, "params": params}
            cache_key_hash = self._generate_hash_key(cache_key_data)
            key = self._generate_cache_key("api_response", cache_key_hash)
            
            ttl = ttl or self.default_ttl
            
            cache_data = {
                "url": url,
                "params": params,
                "response": response,
                "cached_at": datetime.now().isoformat(),
                "ttl": ttl
            }
            
            success = await self.redis.set(key, cache_data, expire=ttl)
            if success:
                logger.debug(f"Cached API response for {url}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to cache API response for {url}: {e}")
            return False
    
    async def get_cached_api_response(
        self,
        url: str,
        params: Dict[str, Any]
    ) -> Optional[Any]:
        """Get cached API response"""
        try:
            cache_key_data = {"url": url, "params": params}
            cache_key_hash = self._generate_hash_key(cache_key_data)
            key = self._generate_cache_key("api_response", cache_key_hash)
            
            cache_data = await self.redis.get(key)
            
            if cache_data:
                logger.debug(f"Cache hit for API response {url}")
                return cache_data.get("response")
            
            logger.debug(f"Cache miss for API response {url}")
            return None
            
        except Exception as e:
            logger.error(f"Failed to get cached API response for {url}: {e}")
            return None
    
    # LLM Response Caching
    async def cache_llm_response(
        self,
        provider: str,
        model: str,
        prompt: str,
        system_prompt: str,
        response: Any,
        ttl: Optional[int] = None
    ) -> bool:
        """Cache LLM response"""
        try:
            # Generate cache key from prompt and parameters
            cache_key_data = {
                "provider": provider,
                "model": model,
                "prompt": prompt,
                "system_prompt": system_prompt
            }
            cache_key_hash = self._generate_hash_key(cache_key_data)
            key = self._generate_cache_key("llm_response", cache_key_hash)
            
            ttl = ttl or self.default_ttl
            
            cache_data = {
                "provider": provider,
                "model": model,
                "prompt": prompt,
                "system_prompt": system_prompt,
                "response": response,
                "cached_at": datetime.now().isoformat(),
                "ttl": ttl
            }
            
            success = await self.redis.set(key, cache_data, expire=ttl)
            if success:
                logger.debug(f"Cached LLM response for {provider}/{model}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to cache LLM response: {e}")
            return False
    
    async def get_cached_llm_response(
        self,
        provider: str,
        model: str,
        prompt: str,
        system_prompt: str
    ) -> Optional[Any]:
        """Get cached LLM response"""
        try:
            cache_key_data = {
                "provider": provider,
                "model": model,
                "prompt": prompt,
                "system_prompt": system_prompt
            }
            cache_key_hash = self._generate_hash_key(cache_key_data)
            key = self._generate_cache_key("llm_response", cache_key_hash)
            
            cache_data = await self.redis.get(key)
            
            if cache_data:
                logger.debug(f"Cache hit for LLM response {provider}/{model}")
                return cache_data.get("response")
            
            logger.debug(f"Cache miss for LLM response {provider}/{model}")
            return None
            
        except Exception as e:
            logger.error(f"Failed to get cached LLM response: {e}")
            return None
    
    # Generic Data Caching
    async def cache_data(
        self,
        category: str,
        key: str,
        data: Any,
        ttl: Optional[int] = None
    ) -> bool:
        """Cache generic data"""
        try:
            cache_key = self._generate_cache_key(category, key)
            ttl = ttl or self.default_ttl
            
            cache_data = {
                "data": data,
                "cached_at": datetime.now().isoformat(),
                "ttl": ttl
            }
            
            success = await self.redis.set(cache_key, cache_data, expire=ttl)
            if success:
                logger.debug(f"Cached data for {category}/{key}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to cache data for {category}/{key}: {e}")
            return False
    
    async def get_cached_data(self, category: str, key: str) -> Optional[Any]:
        """Get cached generic data"""
        try:
            cache_key = self._generate_cache_key(category, key)
            cache_data = await self.redis.get(cache_key)
            
            if cache_data:
                logger.debug(f"Cache hit for {category}/{key}")
                return cache_data.get("data")
            
            logger.debug(f"Cache miss for {category}/{key}")
            return None
            
        except Exception as e:
            logger.error(f"Failed to get cached data for {category}/{key}: {e}")
            return None
    
    # Cache Management
    async def invalidate_cache(self, pattern: str) -> int:
        """Invalidate cache entries matching pattern"""
        try:
            keys = await self.redis.keys(f"{self.key_prefix}:{pattern}")
            if keys:
                deleted_count = await self.redis.delete(*keys)
                logger.info(f"Invalidated {deleted_count} cache entries matching {pattern}")
                return deleted_count
            return 0
            
        except Exception as e:
            logger.error(f"Failed to invalidate cache for pattern {pattern}: {e}")
            return 0
    
    async def clear_all_cache(self) -> bool:
        """Clear all cache entries"""
        try:
            keys = await self.redis.keys(f"{self.key_prefix}:*")
            if keys:
                await self.redis.delete(*keys)
                logger.info(f"Cleared {len(keys)} cache entries")
            return True
            
        except Exception as e:
            logger.error(f"Failed to clear cache: {e}")
            return False
    
    async def get_cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics"""
        try:
            stats = {
                "total_entries": 0,
                "categories": {},
                "memory_usage": 0
            }
            
            # Get all cache keys
            keys = await self.redis.keys(f"{self.key_prefix}:*")
            stats["total_entries"] = len(keys)
            
            # Categorize keys
            for key in keys:
                parts = key.split(":")
                if len(parts) >= 3:
                    category = parts[2]
                    if category not in stats["categories"]:
                        stats["categories"][category] = 0
                    stats["categories"][category] += 1
            
            # Get Redis memory info
            redis_info = await self.redis.info()
            stats["memory_usage"] = redis_info.get("used_memory", 0)
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to get cache stats: {e}")
            return {}
    
    async def cleanup_expired_cache(self) -> int:
        """Clean up expired cache entries (Redis handles TTL automatically, but this can be used for manual cleanup)"""
        try:
            # Redis automatically handles TTL, but we can check for any orphaned entries
            keys = await self.redis.keys(f"{self.key_prefix}:*")
            cleaned_count = 0
            
            for key in keys:
                # Check if key exists (Redis will return None for expired keys)
                if not await self.redis.exists(key):
                    cleaned_count += 1
            
            if cleaned_count > 0:
                logger.info(f"Cleaned up {cleaned_count} expired cache entries")
            
            return cleaned_count
            
        except Exception as e:
            logger.error(f"Failed to cleanup expired cache: {e}")
            return 0
