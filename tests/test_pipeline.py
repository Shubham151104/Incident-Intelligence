import pytest
import pytest_asyncio
from datetime import datetime
from uuid import uuid4

from ingestion.schema import NormalisedEvent
from processing.aggregator import SlidingWindowAggregator
from processing.anomaly_detector import AnomalyDetector


@pytest_asyncio.fixture
async def aggregator():
    """Create a fresh aggregator for each test."""
    agg = SlidingWindowAggregator(window_ms=60000)
    return agg


@pytest_asyncio.fixture
async def detector():
    """Create a fresh anomaly detector for each test."""
    det = AnomalyDetector(z_threshold=2.0, min_history=3)
    return det


@pytest.mark.asyncio
async def test_event_flows_through_aggregator(aggregator):
    """Test that events are properly aggregated by service:metric key."""
    # Create test events
    base_ts = int(datetime.now().timestamp() * 1000)
    
    events = [
        NormalisedEvent(
            ts=base_ts + i * 1000,
            service="api-service",
            env="prod",
            type="metric",
            severity=50,
            payload={"__name__": "response_time", "value": 100 + i * 10},
            tags=[]
        )
        for i in range(5)
    ]
    
    # Ingest events
    for event in events:
        aggregator.ingest(event)
    
    # Get snapshot
    snapshot = aggregator.snapshot()
    
    # Verify
    key = "api-service:response_time"
    assert key in snapshot
    
    metric_data = snapshot[key]
    assert metric_data["count"] == 5
    assert metric_data["min"] == 100.0
    assert metric_data["max"] == 140.0
    assert abs(metric_data["avg"] - 120.0) < 0.01  # (100+110+120+130+140)/5 = 120
    
    # EWMA should be calculated
    assert metric_data["ewma"] > 0


@pytest.mark.asyncio
async def test_anomaly_detector_identifies_spike(detector):
    """Test that anomaly detector identifies anomalous values."""
    base_ts = int(datetime.now().timestamp() * 1000)
    
    # First, ingest normal baseline values
    normal_events = [
        NormalisedEvent(
            ts=base_ts + i * 1000,
            service="db-service",
            env="prod",
            type="metric",
            severity=30,
            payload={"__name__": "cpu_usage", "value": 50.0},
            tags=[]
        )
        for i in range(5)
    ]
    
    for event in normal_events:
        anomaly = detector.ingest(event)
        assert anomaly is None  # No anomalies in normal baseline
    
    # Now ingest an anomalous spike
    spike_event = NormalisedEvent(
        ts=base_ts + 6000,
        service="db-service",
        env="prod",
        type="metric",
        severity=80,
        payload={"__name__": "cpu_usage", "value": 150.0},  # Spike!
        tags=[]
    )
    
    anomaly = detector.ingest(spike_event)
    
    # Verify anomaly detected
    assert anomaly is not None
    assert anomaly["key"] == "db-service:cpu_usage"
    assert anomaly["value"] == 150.0
    assert anomaly["type"] == "z_score"
    assert anomaly["z_score"] > 2.0  # Should exceed threshold
    assert anomaly["severity"] > 0
