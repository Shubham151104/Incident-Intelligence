import pytest
import pytest_asyncio
from datetime import datetime

from ingestion.schema import NormalisedEvent
from processing.aggregator import SlidingWindowAggregator
from processing.anomaly_detector import AnomalyDetector
from processing.baseline_store import BaselineStore
from processing.dependency_graph import DependencyGraph
from processing.blast_radius import BlastRadiusEstimator


@pytest_asyncio.fixture
async def aggregator():
    """Create a fresh aggregator for each test."""
    agg = SlidingWindowAggregator(window_ms=60000)
    return agg




@pytest_asyncio.fixture
async def baseline_store(redis_url="redis://localhost:6379"):
    """Create a fresh baseline store for each test."""
    from config.settings import settings
    store = BaselineStore(settings.REDIS_URL)
    yield store
    await store.close()


@pytest_asyncio.fixture
async def dependency_graph():
    """Create a fresh dependency graph for each test."""
    return DependencyGraph()


@pytest_asyncio.fixture
async def blast_radius_estimator(dependency_graph):
    """Create a blast radius estimator with fresh graph."""
    return BlastRadiusEstimator(dependency_graph)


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
async def test_baseline_store_initialises_and_updates(baseline_store):
    """Test that BaselineStore initialises on first update and returns values."""
    # First update should initialise baseline
    ewma, variance = await baseline_store.update_baseline("test-service", "cpu", 50.0)
    
    # Verify baseline was created
    stored_ewma, stored_variance = await baseline_store.get_baseline("test-service", "cpu")
    assert stored_ewma == 50.0
    assert stored_variance == 0.0
    
    # Update with new value
    ewma2, variance2 = await baseline_store.update_baseline("test-service", "cpu", 60.0)
    
    # EWMA should move toward new value
    assert ewma2 > 50.0
    assert ewma2 < 60.0
    # Variance should be non-zero now
    assert variance2 > 0.0


@pytest.mark.asyncio
async def test_baseline_store_returns_none_for_unknown(baseline_store):
    """Test that get_baseline returns (None, None) for unknown services."""
    ewma, variance = await baseline_store.get_baseline("unknown-service", "metric")
    assert ewma is None
    assert variance is None


@pytest.mark.asyncio
async def test_dependency_graph_adds_and_traverses(dependency_graph):
    """Test dependency graph edge addition and traversal."""
    # Add edges: api -> auth -> db
    dependency_graph.add_edge("api", "auth")
    dependency_graph.add_edge("auth", "db")
    
    # Test get_dependencies (upstream)
    auth_deps = dependency_graph.get_dependencies("auth")
    assert "api" in auth_deps
    
    db_deps = dependency_graph.get_dependencies("db")
    assert "auth" in db_deps
    
    # Test get_dependents (downstream)
    api_dependents = dependency_graph.get_dependents("api")
    services = [d["service"] for d in api_dependents]
    assert "auth" in services
    assert "db" in services
    
    # Verify depths
    auth_depth = next(d["depth"] for d in api_dependents if d["service"] == "auth")
    db_depth = next(d["depth"] for d in api_dependents if d["service"] == "db")
    assert auth_depth == 1
    assert db_depth == 2


@pytest.mark.asyncio
async def test_dependency_graph_loads_from_traces(dependency_graph):
    """Test building graph from OpenTelemetry spans."""
    spans = [
        {"service": "auth", "parent_service": "api"},
        {"service": "db", "parent_service": "auth"},
        {"service": "cache", "parent_service": "api"}
    ]
    
    dependency_graph.load_from_traces(spans)
    
    # Verify edges created
    api_dependents = dependency_graph.get_dependents("api")
    services = [d["service"] for d in api_dependents]
    assert "auth" in services
    assert "cache" in services


@pytest.mark.asyncio
async def test_blast_radius_estimates_risk(blast_radius_estimator, dependency_graph):
    """Test blast radius risk estimation decays with depth."""
    # Setup: api -> auth -> db -> cache
    dependency_graph.add_edge("api", "auth")
    dependency_graph.add_edge("auth", "db")
    dependency_graph.add_edge("db", "cache")
    
    # Estimate blast radius for api
    blast = blast_radius_estimator.estimate("api")
    
    # Should have 3 dependents
    assert len(blast) == 3
    
    # Verify risk decays with depth
    risks = {item["service"]: item["risk"] for item in blast}
    depths = {item["service"]: item["depth"] for item in blast}
    
    # auth at depth 1 should have highest risk
    assert risks["auth"] == 0.7
    assert depths["auth"] == 1
    
    # db at depth 2 should have lower risk
    assert risks["db"] == 0.49  # 0.7^2 rounded
    assert depths["db"] == 2
    
    # cache at depth 3 should have lowest risk
    assert risks["cache"] == 0.34  # 0.7^3 rounded
    assert depths["cache"] == 3
    
    # Verify sorted by risk descending
    for i in range(len(blast) - 1):
        assert blast[i]["risk"] >= blast[i + 1]["risk"]


@pytest.mark.asyncio
async def test_blast_radius_empty_for_leaf_service(blast_radius_estimator, dependency_graph):
    """Test that leaf services have no blast radius."""
    dependency_graph.add_edge("api", "auth")
    
    # auth is a leaf - no downstream services
    blast = blast_radius_estimator.estimate("auth")
    assert blast == []


@pytest.mark.asyncio
async def test_anomaly_detector_with_baseline_store(baseline_store):
    """Test new AnomalyDetector using BaselineStore."""
    from config.settings import settings
    detector = AnomalyDetector(baseline_store)
    
    base_ts = int(datetime.now().timestamp() * 1000)
    
    # First few events establish baseline - no anomaly
    for i in range(3):
        event = NormalisedEvent(
            ts=base_ts + i * 1000,
            service="test-service",
            env="prod",
            type="metric",
            severity=50,
            payload={"__name__": "cpu", "value": 50.0},
            tags=[]
        )
        result = await detector.check(event)
        assert result is None  # No baseline yet or no anomaly
    
    # Now send an anomalous spike
    spike_event = NormalisedEvent(
        ts=base_ts + 4000,
        service="test-service",
        env="prod",
        type="metric",
        severity=80,
        payload={"__name__": "cpu", "value": 200.0},  # Big spike
        tags=[]
    )
    
    result = await detector.check(spike_event)
    
    # Should detect anomaly
    assert result is not None
    assert result["service"] == "test-service"
    assert result["metric"] == "cpu"
    assert result["current_value"] == 200.0
    assert result["z_score"] > settings.ANOMALY_Z_THRESHOLD
    assert "baseline_ewma" in result
    assert "severity" in result
