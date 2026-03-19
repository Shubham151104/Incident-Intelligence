import math
import time
from collections import deque
from typing import Dict, List, Any, Optional, Deque
from config.settings import settings
from ingestion.schema import NormalisedEvent


class MetricHistory:
    """Tracks history of a single metric for statistical calculations."""
    
    def __init__(self, window_ms: int = 300000):  # 5 minute default
        self.window_ms = window_ms
        self.values: Deque[tuple[int, float]] = deque()
        self.mean: float = 0.0
        self.m2: float = 0.0  # For Welford's online variance algorithm
        self.count: int = 0
    
    def update(self, ts: int, value: float) -> None:
        """Add a new value and recalculate statistics."""
        self.values.append((ts, value))
        self._prune(ts)
        self._recalculate_stats()
    
    def _prune(self, current_ts: int) -> None:
        """Remove values older than window."""
        cutoff = current_ts - self.window_ms
        while self.values and self.values[0][0] < cutoff:
            self.values.popleft()
    
    def _recalculate_stats(self) -> None:
        """Recalculate mean and variance using Welford's algorithm."""
        if not self.values:
            self.mean = 0.0
            self.m2 = 0.0
            self.count = 0
            return
        
        # Welford's online algorithm
        self.mean = 0.0
        self.m2 = 0.0
        self.count = len(self.values)
        
        for i, (_, value) in enumerate(self.values, 1):
            delta = value - self.mean
            self.mean += delta / i
            delta2 = value - self.mean
            self.m2 += delta * delta2
    
    def get_stats(self) -> Dict[str, float]:
        """Get current mean and standard deviation."""
        variance = self.m2 / self.count if self.count > 1 else 0.0
        std_dev = math.sqrt(variance)
        return {
            "mean": self.mean,
            "std_dev": std_dev,
            "count": self.count
        }


class AnomalyDetector:
    """Detects anomalies using z-score and threshold-based methods."""
    
    def __init__(
        self,
        z_threshold: float = settings.ANOMALY_Z_THRESHOLD,
        min_history: int = 10
    ):
        self.z_threshold = z_threshold
        self.min_history = min_history
        self.metric_histories: Dict[str, MetricHistory] = {}
    
    def ingest(self, event: NormalisedEvent) -> Optional[Dict[str, Any]]:
        """Ingest event and return anomaly if detected."""
        # Extract metric value from payload
        value = event.payload.get("value")
        if value is None:
            return None
        
        try:
            value = float(value)
        except (ValueError, TypeError):
            return None
        
        # Create key from service and metric name
        metric_name = event.payload.get("__name__", "unknown")
        key = f"{event.service}:{metric_name}"
        
        # Get or create history
        if key not in self.metric_histories:
            self.metric_histories[key] = MetricHistory()
        
        history = self.metric_histories[key]
        stats = history.get_stats()
        
        # Check for anomaly if we have enough history
        anomaly = None
        if stats["count"] >= self.min_history and stats["std_dev"] > 0:
            z_score = abs(value - stats["mean"]) / stats["std_dev"]
            if z_score > self.z_threshold:
                anomaly = {
                    "key": key,
                    "value": value,
                    "expected": stats["mean"],
                    "z_score": z_score,
                    "threshold": self.z_threshold,
                    "severity": self._calculate_severity(z_score),
                    "type": "z_score"
                }
        
        # Update history with new value
        history.update(event.ts, value)
        
        return anomaly
    
    def _calculate_severity(self, z_score: float) -> int:
        """Convert z-score to severity level (0-100)."""
        # Severity increases with z-score beyond threshold
        # Map z_threshold to severity 50, 2*z_threshold to 100
        ratio = (z_score - self.z_threshold) / self.z_threshold
        severity = 50 + int(ratio * 50)
        return min(100, max(0, severity))
    
    def check_threshold(
        self,
        key: str,
        value: float,
        min_threshold: Optional[float] = None,
        max_threshold: Optional[float] = None
    ) -> Optional[Dict[str, Any]]:
        """Check if value exceeds explicit thresholds."""
        if min_threshold is not None and value < min_threshold:
            return {
                "key": key,
                "value": value,
                "threshold": min_threshold,
                "type": "min_threshold",
                "severity": 75
            }
        
        if max_threshold is not None and value > max_threshold:
            return {
                "key": key,
                "value": value,
                "threshold": max_threshold,
                "type": "max_threshold",
                "severity": 75
            }
        
        return None
