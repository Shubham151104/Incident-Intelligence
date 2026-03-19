import math
import time
from typing import Dict, Any, Optional

from config.settings import settings
from ingestion.schema import NormalisedEvent
from processing.baseline_store import BaselineStore


class AnomalyDetector:
    """Anomaly detector using EWMA baselines and z-score calculation."""
    
    def __init__(self, baseline_store: BaselineStore):
        self.baseline_store = baseline_store
    
    async def check(self, event: NormalisedEvent) -> Optional[Dict[str, Any]]:
        """Check if a metric event represents an anomaly."""
        # Only process metric events
        if event.type != "metric":
            return None
        
        # Extract metric name and value from payload
        metric_name = event.payload.get("__name__")
        value = event.payload.get("value")
        
        if metric_name is None or value is None:
            return None
        
        try:
            numeric_value = float(value)
        except (ValueError, TypeError):
            return None
        
        # Get current baseline
        ewma, variance = await self.baseline_store.get_baseline(event.service, metric_name)
        
        if ewma is None or variance is None:
            # First observation - initialise baseline and return None
            await self.baseline_store.update_baseline(event.service, metric_name, numeric_value)
            return None
        
        # Compute z-score (guard against zero variance)
        std_dev = math.sqrt(variance) if variance > 0 else 0.0
        if std_dev == 0:
            z_score = 0.0
        else:
            z_score = (numeric_value - ewma) / std_dev
        
        # Always update baseline to keep it current
        await self.baseline_store.update_baseline(event.service, metric_name, numeric_value)
        
        # Check against threshold
        threshold = settings.ANOMALY_Z_THRESHOLD
        if abs(z_score) <= threshold:
            return None
        
        # Anomaly detected - calculate severity
        abs_z = abs(z_score)
        if abs_z > 5:
            severity = 90
        elif abs_z > 4:
            severity = 70
        elif abs_z > 3:
            severity = 50
        else:
            severity = 30
        
        return {
            "service": event.service,
            "metric": metric_name,
            "current_value": numeric_value,
            "baseline_ewma": ewma,
            "z_score": z_score,
            "severity": severity,
            "timestamp": int(time.time() * 1000)
        }
