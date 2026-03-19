import json
from typing import Any, Optional, List, Dict
from redis.asyncio import Redis


class Cache:
    """Redis-backed cache with TTL for incident context."""
    
    def __init__(self, redis_url: str):
        self.redis: Redis = Redis.from_url(redis_url, decode_responses=True)
    
    async def set(
        self,
        key: str,
        value: Any,
        ttl_seconds: int = 3600
    ) -> None:
        """Set a value in cache with optional TTL."""
        serialized = json.dumps(value)
        await self.redis.setex(key, ttl_seconds, serialized)
    
    async def get(self, key: str) -> Optional[Any]:
        """Get a value from cache."""
        data = await self.redis.get(key)
        if data:
            return json.loads(data)
        return None
    
    async def delete(self, key: str) -> None:
        """Delete a key from cache."""
        await self.redis.delete(key)
    
    async def exists(self, key: str) -> bool:
        """Check if key exists in cache."""
        result = await self.redis.exists(key)
        return bool(result)
    
    async def ttl(self, key: str) -> int:
        """Get remaining TTL for a key in seconds."""
        return await self.redis.ttl(key)
    
    async def expire(self, key: str, seconds: int) -> None:
        """Set/reset TTL for an existing key."""
        await self.redis.expire(key, seconds)
    
    async def set_aggregated_context(
        self,
        service: str,
        context: Dict[str, Any],
        ttl_seconds: int = 600
    ) -> None:
        """Cache aggregated context for a service."""
        key = f"aggregated:{service}"
        await self.set(key, context, ttl_seconds)
    
    async def get_aggregated_context(self, service: str) -> Optional[Dict[str, Any]]:
        """Get cached aggregated context for a service."""
        key = f"aggregated:{service}"
        return await self.get(key)
    
    async def set_incident_summary(
        self,
        incident_id: str,
        summary: Dict[str, Any],
        ttl_seconds: int = 86400
    ) -> None:
        """Cache incident summary."""
        key = f"incident:{incident_id}"
        await self.set(key, summary, ttl_seconds)
    
    async def get_incident_summary(self, incident_id: str) -> Optional[Dict[str, Any]]:
        """Get cached incident summary."""
        key = f"incident:{incident_id}"
        return await self.get(key)
    
    async def set_rate_limited(
        self,
        key: str,
        window_seconds: int = 60
    ) -> bool:
        """Set a rate limit key if it doesn't exist. Returns True if set, False if already exists."""
        was_set = await self.redis.set(
            f"ratelimit:{key}",
            "1",
            nx=True,
            ex=window_seconds
        )
        return bool(was_set)
    
    async def is_rate_limited(self, key: str) -> bool:
        """Check if a key is currently rate limited."""
        exists = await self.redis.exists(f"ratelimit:{key}")
        return bool(exists)
    
    async def add_to_set(self, key: str, *values: str) -> None:
        """Add values to a Redis set."""
        await self.redis.sadd(key, *values)
    
    async def get_set_members(self, key: str) -> List[str]:
        """Get all members of a Redis set."""
        return list(await self.redis.smembers(key))
    
    async def remove_from_set(self, key: str, *values: str) -> None:
        """Remove values from a Redis set."""
        await self.redis.srem(key, *values)
    
    async def close(self) -> None:
        """Close Redis connection."""
        await self.redis.close()
