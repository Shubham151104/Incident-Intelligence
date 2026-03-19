import time
from typing import Tuple, Optional

from redis.asyncio import Redis

from config.settings import settings


class BaselineStore:
    """Redis-backed store for per-service per-metric EWMA baselines and variances."""
    
    def __init__(self, redis_url: str):
        self.redis: Redis = Redis.from_url(redis_url, decode_responses=True)
        self.alpha: float = settings.EWMA_ALPHA
    
    def _build_key(self, service: str, metric: str) -> str:
        """Build Redis key for baseline storage."""
        return f"baseline:{service}:{metric}"
    
    async def get_baseline(self, service: str, metric: str) -> Tuple[Optional[float], Optional[float]]:
        """Retrieve stored EWMA and variance for a service-metric pair."""
        key = self._build_key(service, metric)
        data = await self.redis.hgetall(key)
        
        if not data:
            return (None, None)
        
        try:
            ewma = float(data.get("ewma", 0.0))
            variance = float(data.get("variance", 0.0))
            return (ewma, variance)
        except (ValueError, TypeError):
            return (None, None)
    
    async def update_baseline(
        self,
        service: str,
        metric: str,
        value: float
    ) -> Tuple[float, float]:
        """Update EWMA and variance for a service-metric pair and store in Redis."""
        key = self._build_key(service, metric)
        
        # Get current baseline or initialise
        current_ewma, current_variance = await self.get_baseline(service, metric)
        
        if current_ewma is None:
            # First observation - initialise with value
            new_ewma = value
            new_variance = 0.0
        else:
            # Apply EWMA formula: ewma = alpha * value + (1 - alpha) * previous_ewma
            new_ewma = self.alpha * value + (1 - self.alpha) * current_ewma
            
            # Update variance using online Welford-style approach adapted for EWMA
            # variance = alpha * (value - ewma)^2 + (1 - alpha) * previous_variance
            deviation = value - new_ewma
            new_variance = self.alpha * (deviation ** 2) + (1 - self.alpha) * current_variance
        
        # Store updated values in Redis hash
        await self.redis.hset(key, mapping={
            "ewma": str(new_ewma),
            "variance": str(new_variance),
            "last_updated": str(int(time.time() * 1000))
        })
        
        return (new_ewma, new_variance)
    
    async def close(self) -> None:
        """Close Redis connection."""
        await self.redis.close()
