import json
from typing import Dict, List, Any

from redis.asyncio import Redis


class MetricStore:
    """Redis-backed metric storage using sorted sets for time series data."""
    
    def __init__(self, redis_url: str):
        self.redis: Redis = Redis.from_url(redis_url, decode_responses=True)
        self.expire_seconds = 7 * 24 * 60 * 60  # 7 days
    
    def _build_key(self, service: str, metric: str) -> str:
        """Build Redis key for metric storage."""
        return f"metrics:{service}:{metric}"
    
    async def write(
        self,
        service: str,
        metric: str,
        value: float,
        timestamp: int
    ) -> None:
        """Write a metric value to Redis sorted set."""
        key = self._build_key(service, metric)
        
        # Store as JSON string with timestamp
        data = json.dumps({"v": value, "ts": timestamp})
        
        # Add to sorted set with timestamp as score
        await self.redis.zadd(key, {data: timestamp})
        
        # Set expiration to 7 days
        await self.redis.expire(key, self.expire_seconds)
    
    async def read_range(
        self,
        service: str,
        metric: str,
        from_ts: int,
        to_ts: int
    ) -> List[Dict[str, Any]]:
        """Read metric values within timestamp range."""
        key = self._build_key(service, metric)
        
        # Get range from sorted set
        results = await self.redis.zrangebyscore(
            key,
            min=from_ts,
            max=to_ts,
            start=0,
            num=-1
        )
        
        # Parse JSON and return sorted by timestamp
        metrics = []
        for item in results:
            try:
                parsed = json.loads(item)
                metrics.append(parsed)
            except json.JSONDecodeError:
                continue
        
        # Sort by timestamp ascending (should already be sorted by Redis)
        metrics.sort(key=lambda x: x.get("ts", 0))
        return metrics
    
    async def close(self) -> None:
        """Close Redis connection."""
        await self.redis.close()
