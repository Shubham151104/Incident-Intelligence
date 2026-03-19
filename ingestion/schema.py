import time
from uuid import UUID, uuid4
from typing import Literal, Dict, List, Any
from pydantic import BaseModel, Field


class NormalisedEvent(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    ts: int
    service: str
    env: str = "prod"
    type: Literal["metric", "log", "trace", "alert"]
    severity: int = Field(ge=0, le=100)
    payload: Dict[str, Any]
    tags: List[str] = []

    @classmethod
    def from_log(cls, raw: dict) -> "NormalisedEvent":
        """Create NormalisedEvent from log data."""
        level = raw.get('level', 'unknown').lower()
        severity_map = {
            'error': 80,
            'warn': 50,
            'warning': 50,
            'info': 20,
            'debug': 10,
            'trace': 5,
            'unknown': 30
        }
        
        severity = severity_map.get(level, 30)
        
        # Build payload with all fields except level
        payload = {k: v for k, v in raw.items() if k != 'level'}
        payload['original_level'] = level
        
        return cls(
            ts=raw.get('ts', int(time.time() * 1000)),
            service=raw.get('service', 'unknown'),
            env=raw.get('env', 'prod'),
            type='log',
            severity=severity,
            payload=payload,
            tags=raw.get('tags', [])
        )

    @classmethod
    def from_metric(cls, raw: dict) -> "NormalisedEvent":
        """Create NormalisedEvent from metric data."""
        metric_name = raw.get('__name__', raw.get('name', 'unknown'))
        value = raw.get('value', 0)
        
        # Convert value to float with error handling
        try:
            numeric_value = float(value)
        except (ValueError, TypeError):
            numeric_value = 0.0
            tags = raw.get('tags', []).copy()
            tags.append('parse_error:value')
        else:
            tags = raw.get('tags', [])
        
        # Build payload with metric-specific fields
        payload = {
            '__name__': metric_name,
            'value': numeric_value,  # Ensure value is stored as float under 'value' key
            'labels': raw.get('labels', {}),
            'timestamp': raw.get('timestamp', raw.get('ts'))
        }
        
        # Add any additional fields
        for k, v in raw.items():
            if k not in ['__name__', 'name', 'value', 'labels', 'timestamp', 'ts', 'service', 'env', 'tags']:
                payload[k] = v
        
        return cls(
            ts=raw.get('ts', int(time.time() * 1000)),
            service=raw.get('service', 'unknown'),
            env=raw.get('env', 'prod'),
            type='metric',
            severity=0,  # Metrics don't have inherent severity
            payload=payload,
            tags=tags
        )

    @classmethod
    def from_trace(cls, raw: dict) -> "NormalisedEvent":
        """Create NormalisedEvent from trace data."""
        tags = raw.get('tags', []).copy()
        
        # Extract trace_id and span_id into tags if present
        if 'trace_id' in raw:
            tags.append(f"trace_id:{raw['trace_id']}")
        if 'span_id' in raw:
            tags.append(f"span_id:{raw['span_id']}")
        
        # Determine severity based on HTTP status code
        severity = 0  # Default
        http_status = raw.get('http_status', raw.get('status_code'))
        if http_status:
            if isinstance(http_status, str):
                try:
                    http_status = int(http_status)
                except ValueError:
                    http_status = 0
            
            if http_status >= 500:
                severity = 70
            elif http_status >= 400:
                severity = 40
            elif http_status >= 200:
                severity = 0
        
        # Build payload with trace-specific fields
        payload = {
            'duration': float(raw.get('duration', 0)),  # Ensure duration is stored as float
            'operation': raw.get('operation', 'unknown'),
            'component': raw.get('component', 'unknown')
        }
        
        # Add any additional fields
        for k, v in raw.items():
            if k not in ['trace_id', 'span_id', 'tags', 'ts', 'service', 'env', 'http_status', 'status_code']:
                payload[k] = v
        
        return cls(
            ts=raw.get('ts', int(time.time() * 1000)),
            service=raw.get('service', 'unknown'),
            env=raw.get('env', 'prod'),
            type='trace',
            severity=severity,
            payload=payload,
            tags=tags
        )

    @classmethod
    def from_alert(cls, raw: dict) -> "NormalisedEvent":
        """Create NormalisedEvent from alert data."""
        # Determine severity based on alert status
        status = raw.get('status', 'unknown').lower()
        if status in ['firing', 'active', 'triggered']:
            severity = 90
        elif status in ['resolved', 'cleared', 'recovered']:
            severity = 0
        else:
            severity = 50  # Unknown status
        
        # Build payload with alert-specific fields
        payload = {
            'alert_name': raw.get('alert_name', raw.get('name', 'unknown')),
            'status': status,
            'summary': raw.get('summary', ''),
            'description': raw.get('description', ''),
            'starts_at': raw.get('starts_at'),
            'ends_at': raw.get('ends_at'),
            'generator_url': raw.get('generator_url', ''),
            'labels': raw.get('labels', {}),
            'annotations': raw.get('annotations', {})
        }
        
        # Add any additional fields
        for k, v in raw.items():
            if k not in ['alert_name', 'name', 'status', 'summary', 'description', 'starts_at', 'ends_at', 'generator_url', 'labels', 'annotations', 'ts', 'service', 'env', 'tags']:
                payload[k] = v
        
        return cls(
            ts=raw.get('ts', int(time.time() * 1000)),
            service=raw.get('service', 'unknown'),
            env=raw.get('env', 'prod'),
            type='alert',
            severity=severity,
            payload=payload,
            tags=raw.get('tags', [])
        )
