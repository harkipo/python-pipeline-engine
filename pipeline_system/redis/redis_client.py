"""
Redis client wrapper for async operations
"""

import asyncio
import json
import logging
from typing import Any, Dict, List, Optional, Union
import aioredis
from aioredis import Redis

logger = logging.getLogger(__name__)


class RedisClient:
    """Async Redis client wrapper with connection pooling"""
    
    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        max_connections: int = 10,
        decode_responses: bool = True
    ):
        self.host = host
        self.port = port
        self.db = db
        self.password = password
        self.max_connections = max_connections
        self.decode_responses = decode_responses
        self._pool: Optional[aioredis.ConnectionPool] = None
        self._redis: Optional[Redis] = None
    
    async def connect(self) -> None:
        """Establish Redis connection pool"""
        try:
            self._pool = aioredis.ConnectionPool.from_url(
                f"redis://{self.host}:{self.port}/{self.db}",
                password=self.password,
                max_connections=self.max_connections,
                decode_responses=self.decode_responses
            )
            self._redis = aioredis.Redis(connection_pool=self._pool)
            
            # Test connection
            await self._redis.ping()
            logger.info(f"Connected to Redis at {self.host}:{self.port}")
            
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    async def disconnect(self) -> None:
        """Close Redis connection"""
        if self._redis:
            await self._redis.close()
        if self._pool:
            await self._pool.disconnect()
        logger.info("Disconnected from Redis")
    
    @property
    def redis(self) -> Redis:
        """Get Redis client instance"""
        if not self._redis:
            raise RuntimeError("Redis client not connected. Call connect() first.")
        return self._redis
    
    # Key-Value Operations
    async def set(self, key: str, value: Any, expire: Optional[int] = None) -> bool:
        """Set a key-value pair with optional expiration"""
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value)
            return await self.redis.set(key, value, ex=expire)
        except Exception as e:
            logger.error(f"Failed to set key {key}: {e}")
            return False
    
    async def get(self, key: str) -> Optional[Any]:
        """Get value by key"""
        try:
            value = await self.redis.get(key)
            if value is None:
                return None
            
            # Try to parse as JSON, fallback to string
            try:
                return json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return value
                
        except Exception as e:
            logger.error(f"Failed to get key {key}: {e}")
            return None
    
    async def delete(self, *keys: str) -> int:
        """Delete one or more keys"""
        try:
            return await self.redis.delete(*keys)
        except Exception as e:
            logger.error(f"Failed to delete keys {keys}: {e}")
            return 0
    
    async def exists(self, key: str) -> bool:
        """Check if key exists"""
        try:
            return bool(await self.redis.exists(key))
        except Exception as e:
            logger.error(f"Failed to check existence of key {key}: {e}")
            return False
    
    # List Operations (for queues)
    async def lpush(self, key: str, *values: Any) -> int:
        """Push values to the left of a list"""
        try:
            serialized_values = []
            for value in values:
                if isinstance(value, (dict, list)):
                    serialized_values.append(json.dumps(value))
                else:
                    serialized_values.append(str(value))
            return await self.redis.lpush(key, *serialized_values)
        except Exception as e:
            logger.error(f"Failed to lpush to {key}: {e}")
            return 0
    
    async def rpop(self, key: str) -> Optional[Any]:
        """Pop value from the right of a list"""
        try:
            value = await self.redis.rpop(key)
            if value is None:
                return None
            
            # Try to parse as JSON, fallback to string
            try:
                return json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return value
                
        except Exception as e:
            logger.error(f"Failed to rpop from {key}: {e}")
            return None
    
    async def llen(self, key: str) -> int:
        """Get length of a list"""
        try:
            return await self.redis.llen(key)
        except Exception as e:
            logger.error(f"Failed to get length of {key}: {e}")
            return 0
    
    # Set Operations
    async def sadd(self, key: str, *values: Any) -> int:
        """Add values to a set"""
        try:
            serialized_values = []
            for value in values:
                if isinstance(value, (dict, list)):
                    serialized_values.append(json.dumps(value))
                else:
                    serialized_values.append(str(value))
            return await self.redis.sadd(key, *serialized_values)
        except Exception as e:
            logger.error(f"Failed to sadd to {key}: {e}")
            return 0
    
    async def smembers(self, key: str) -> set:
        """Get all members of a set"""
        try:
            members = await self.redis.smembers(key)
            result = set()
            for member in members:
                try:
                    result.add(json.loads(member))
                except (json.JSONDecodeError, TypeError):
                    result.add(member)
            return result
        except Exception as e:
            logger.error(f"Failed to get members of {key}: {e}")
            return set()
    
    # Hash Operations
    async def hset(self, key: str, field: str, value: Any) -> int:
        """Set field in hash"""
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value)
            return await self.redis.hset(key, field, value)
        except Exception as e:
            logger.error(f"Failed to hset {key}.{field}: {e}")
            return 0
    
    async def hget(self, key: str, field: str) -> Optional[Any]:
        """Get field from hash"""
        try:
            value = await self.redis.hget(key, field)
            if value is None:
                return None
            
            try:
                return json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return value
                
        except Exception as e:
            logger.error(f"Failed to hget {key}.{field}: {e}")
            return None
    
    async def hgetall(self, key: str) -> Dict[str, Any]:
        """Get all fields from hash"""
        try:
            data = await self.redis.hgetall(key)
            result = {}
            for field, value in data.items():
                try:
                    result[field] = json.loads(value)
                except (json.JSONDecodeError, TypeError):
                    result[field] = value
            return result
        except Exception as e:
            logger.error(f"Failed to hgetall {key}: {e}")
            return {}
    
    # Pub/Sub Operations
    async def publish(self, channel: str, message: Any) -> int:
        """Publish message to channel"""
        try:
            if isinstance(message, (dict, list)):
                message = json.dumps(message)
            return await self.redis.publish(channel, message)
        except Exception as e:
            logger.error(f"Failed to publish to {channel}: {e}")
            return 0
    
    async def subscribe(self, *channels: str):
        """Subscribe to channels"""
        try:
            pubsub = self.redis.pubsub()
            await pubsub.subscribe(*channels)
            return pubsub
        except Exception as e:
            logger.error(f"Failed to subscribe to {channels}: {e}")
            raise
    
    # Utility Methods
    async def keys(self, pattern: str = "*") -> List[str]:
        """Get keys matching pattern"""
        try:
            return await self.redis.keys(pattern)
        except Exception as e:
            logger.error(f"Failed to get keys with pattern {pattern}: {e}")
            return []
    
    async def flushdb(self) -> bool:
        """Flush current database"""
        try:
            await self.redis.flushdb()
            return True
        except Exception as e:
            logger.error(f"Failed to flush database: {e}")
            return False
    
    async def info(self) -> Dict[str, Any]:
        """Get Redis server info"""
        try:
            info = await self.redis.info()
            return info
        except Exception as e:
            logger.error(f"Failed to get Redis info: {e}")
            return {}
