import time
from typing import Dict, List, Any, Optional

from redis.asyncio import Redis

from processing.dependency_graph import DependencyGraph


class CausalChainBuilder:
    """Builds causal chains of events leading to an anomaly using dependency graph."""
    
    def __init__(self, dependency_graph: DependencyGraph, redis_client: Redis):
        self.graph = dependency_graph
        self.redis = redis_client
        self.stream_key = "events:raw"
    
    async def build_chain(
        self,
        anomaly: Dict[str, Any],
        window_minutes: int = 10
    ) -> List[Dict[str, Any]]:
        """Build a causal chain of events leading to the anomaly."""
        anomalous_service = anomaly.get("service")
        if not anomalous_service:
            return []
        
        # Get anomaly timestamp (default to now if not provided)
        anomaly_ts = anomaly.get("timestamp", int(time.time() * 1000))
        window_ms = window_minutes * 60 * 1000
        start_ts = anomaly_ts - window_ms
        
        # Get upstream dependencies
        upstream_services = self.graph.get_dependencies(anomalous_service)
        if not upstream_services:
            return []
        
        # Collect events from all upstream services
        all_events = []
        
        for service in upstream_services:
            events = await self._get_events_for_service(
                service,
                start_ts,
                anomaly_ts
            )
            all_events.extend(events)
        
        # Sort by timestamp descending (most recent first)
        all_events.sort(key=lambda x: x.get("ts", 0), reverse=True)
        
        # Cap at 10 items
        all_events = all_events[:10]
        
        # Format results
        result = []
        for event in all_events:
            event_ts = event.get("ts", anomaly_ts)
            t_minus_ms = anomaly_ts - event_ts
            t_minus_minutes = t_minus_ms / (60 * 1000)
            
            result.append({
                "service": event.get("service", "unknown"),
                "event_type": event.get("type", "unknown"),
                "description": self._build_description(event),
                "t_minus_minutes": round(t_minus_minutes, 2)
            })
        
        return result
    
    async def _get_events_for_service(
        self,
        service: str,
        start_ts: int,
        end_ts: int
    ) -> List[Dict[str, Any]]:
        """Get events for a service within time window."""
        events = []
        
        # Try to query using XREVRANGE on the events stream
        try:
            # XREVRANGE stream end start COUNT 100
            stream_events = await self.redis.xrevrange(
                self.stream_key,
                max=str(end_ts),
                min=str(start_ts),
                count=100
            )
            
            for event_id, fields in stream_events:
                # Parse event data
                if b"event" in fields:
                    import json
                    event_data = json.loads(fields[b"event"])
                    
                    # Check if this event belongs to the target service
                    if event_data.get("service") == service:
                        events.append(event_data)
                        
        except Exception:
            # Fallback: if stream query fails, return empty list
            pass
        
        return events
    
    def _build_description(self, event: Dict[str, Any]) -> str:
        """Build a human-readable description of an event."""
        event_type = event.get("type", "unknown")
        payload = event.get("payload", {})
        
        if event_type == "log":
            level = payload.get("original_level", "unknown")
            msg = payload.get("message", payload.get("msg", ""))
            return f"[{level.upper()}] {msg[:100]}"
        
        elif event_type == "metric":
            name = payload.get("__name__", "unknown")
            value = payload.get("value", "unknown")
            return f"Metric {name} = {value}"
        
        elif event_type == "trace":
            operation = payload.get("operation", "unknown")
            duration = payload.get("duration", 0)
            return f"Trace: {operation} ({duration:.2f}ms)"
        
        elif event_type == "alert":
            alert_name = payload.get("alert_name", "unknown")
            status = payload.get("status", "unknown")
            return f"Alert: {alert_name} ({status})"
        
        else:
            return f"Event type: {event_type}"
    
    def to_dict(self) -> Dict[str, Any]:
        """Serialize builder state."""
        return {
            "graph": self.graph.to_dict()
        }
