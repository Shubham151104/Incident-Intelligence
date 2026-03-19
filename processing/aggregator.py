import time
from collections import deque
from typing import Dict, List, Any, Deque
from config.settings import settings
from ingestion.schema import NormalisedEvent


class EWMAMetric:
    """Tracks EWMA for a single metric series."""
    
    def __init__(self, alpha: float = settings.EWMA_ALPHA):
        self.alpha = alpha
        self.ewma: float = 0.0
        self.initialised: bool = False
    
    def update(self, value: float) -> float:
        """Update EWMA with new value and return current EWMA."""
        if not self.initialised:
            self.ewma = value
            self.initialised = True
        else:
            self.ewma = self.alpha * value + (1 - self.alpha) * self.ewma
        return self.ewma
    
    def get(self) -> float:
        """Get current EWMA value."""
        return self.ewma


class SlidingWindowAggregator:
    """Aggregates normalised events into sliding windows with EWMA."""
    
    def __init__(self, window_ms: int = 60000, alpha: float = settings.EWMA_ALPHA):
        self.window_ms = window_ms
        self.alpha = alpha
        self.buckets: Dict[str, Deque[tuple[int, float]]] = {}
        self.ewma_metrics: Dict[str, EWMAMetric] = {}
    
    def ingest(self, event: NormalisedEvent) -> None:
        """Ingest a single event into the aggregator."""
        # Create key from service and metric type from payload
        metric_name = event.payload.get("__name__", "unknown")
        key = f"{event.service}:{metric_name}"
        
        # Extract value from payload
        value = event.payload.get("value")
        if value is None:
            return
        
        try:
            value = float(value)
        except (ValueError, TypeError):
            return
        
        # Initialise bucket if needed
        if key not in self.buckets:
            self.buckets[key] = deque()
            self.ewma_metrics[key] = EWMAMetric(alpha=self.alpha)
        
        # Add event to bucket
        self.buckets[key].append((event.ts, value))
        
        # Update EWMA
        self.ewma_metrics[key].update(value)
        
        # Prune old entries
        self._prune(key, event.ts)
    
    def _prune(self, key: str, current_ts: int) -> None:
        """Remove entries older than window_ms."""
        bucket = self.buckets[key]
        cutoff = current_ts - self.window_ms
        
        while bucket and bucket[0][0] < cutoff:
            bucket.popleft()
    
    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Return current snapshot of all aggregated metrics."""
        result = {}
        current_ts = int(time.time() * 1000)
        
        for key, bucket in self.buckets.items():
            if not bucket:
                continue
            
            # Prune before snapshot
            self._prune(key, current_ts)
            
            if not bucket:
                continue
            
            values = [v for _, v in bucket]
            ewma = self.ewma_metrics[key].get()
            
            result[key] = {
                "count": len(values),
                "sum": sum(values),
                "min": min(values),
                "max": max(values),
                "avg": sum(values) / len(values) if values else 0.0,
                "ewma": ewma,
                "last_ts": bucket[-1][0]
            }
        
        return result
    
    def get_ewma(self, key: str) -> float:
        """Get EWMA for a specific key."""
        if key in self.ewma_metrics:
            return self.ewma_metrics[key].get()
        return 0.0
