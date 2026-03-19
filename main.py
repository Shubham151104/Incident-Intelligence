import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional

import asyncpg
import httpx
from fastapi import FastAPI
from redis.asyncio import Redis

from config.settings import settings
from ingestion.stream_router import StreamRouter
from processing.baseline_store import BaselineStore
from processing.dependency_graph import DependencyGraph
from processing.anomaly_detector import AnomalyDetector
from processing.causal_chain import CausalChainBuilder
from processing.blast_radius import BlastRadiusEstimator
from ai.rag_store import RAGStore
from ai.context_assembler import assemble_context
from ai.reasoning_engine import stream_analysis
from storage.incident_store import IncidentStore, SCHEMA_SQL
from storage.metric_store import MetricStore
from output.websocket_manager import ConnectionManager, MSG_INCIDENT_NEW, MSG_ANALYSIS_TOKEN, MSG_ANALYSIS_COMPLETE
from output.alert_dispatcher import AlertDispatcher
from output.api_routes import router as api_router, set_dependencies as set_api_dependencies
from output.ws_routes import router as ws_router, set_incident_store, connection_manager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class AppState:
    """Application state container for startup/shutdown lifecycle."""
    redis: Optional[Redis] = None
    pg_pool: Optional[asyncpg.Pool] = None
    baseline_store: Optional[BaselineStore] = None
    dependency_graph: Optional[DependencyGraph] = None
    anomaly_detector: Optional[AnomalyDetector] = None
    causal_chain_builder: Optional[CausalChainBuilder] = None
    blast_radius_estimator: Optional[BlastRadiusEstimator] = None
    rag_store: Optional[RAGStore] = None
    incident_store: Optional[IncidentStore] = None
    metric_store: Optional[MetricStore] = None
    connection_manager: Optional[ConnectionManager] = None
    alert_dispatcher: Optional[AlertDispatcher] = None
    stream_router: Optional[StreamRouter] = None
    http_client: Optional[httpx.AsyncClient] = None
    processing_task: Optional[asyncio.Task] = None


state = AppState()


async def processing_loop() -> None:
    """Main processing loop: consume events, detect anomalies, analyze incidents."""
    logger.info("Processing loop started")
    
    while True:
        try:
            # Get event from stream router
            events = await state.stream_router.consume(
                group="processor_group",
                consumer="processor_1",
                count=1
            )
            
            if not events:
                await asyncio.sleep(0.1)
                continue
            
            event = events[0]
            
            # Store metric for time series
            if event.type == "metric" and event.payload.get("__name__"):
                try:
                    value = float(event.payload.get("value", 0))
                    await state.metric_store.write(
                        service=event.service,
                        metric=event.payload["__name__"],
                        value=value,
                        timestamp=event.ts
                    )
                except (ValueError, TypeError):
                    pass
            
            # Check for anomaly
            if not state.anomaly_detector:
                continue
                
            anomaly = await state.anomaly_detector.check(event)
            
            if not anomaly:
                continue
            
            logger.info(f"Anomaly detected for {anomaly['service']}: {anomaly['metric']}")
            
            # Build context
            causal_chain = []
            blast_radius = []
            similar_incidents = []
            
            if state.causal_chain_builder:
                causal_chain = await state.causal_chain_builder.build_chain(
                    anomaly["service"],
                    anomaly.get("timestamp", event.ts)
                )
            
            if state.blast_radius_estimator:
                blast_radius = state.blast_radius_estimator.estimate(anomaly["service"])
            
            if state.rag_store:
                similar_incidents = await state.rag_store.find_similar(
                    assemble_context(anomaly, causal_chain, blast_radius, []),
                    n=3
                )
            
            # Assemble context for LLM
            context = {
                "anomaly": anomaly,
                "causal_chain": causal_chain,
                "blast_radius": blast_radius,
                "similar_incidents": similar_incidents
            }
            
            # Stream analysis and collect tokens
            analysis_tokens = []
            async for token in stream_analysis(context):
                analysis_tokens.append(token)
                
                # Broadcast token to all connected clients
                if state.connection_manager:
                    await state.connection_manager.broadcast({
                        "type": MSG_ANALYSIS_TOKEN,
                        "token": token,
                        "service": anomaly["service"],
                        "metric": anomaly["metric"]
                    })
            
            # Combine tokens into full analysis
            full_response = "".join(analysis_tokens)
            
            try:
                # Parse and validate analysis
                import json
                analysis_data = json.loads(full_response)
                
                # Create incident
                if state.incident_store:
                    incident_id = await state.incident_store.create_incident(
                        service=anomaly["service"],
                        severity=analysis_data.get("severity", "SEV-3"),
                        analysis=analysis_data
                    )
                    
                    logger.info(f"Incident created: {incident_id}")
                    
                    # Broadcast new incident
                    await state.connection_manager.broadcast({
                        "type": MSG_INCIDENT_NEW,
                        "incident": {
                            "id": incident_id,
                            "service": anomaly["service"],
                            "severity": analysis_data.get("severity"),
                            "summary": analysis_data.get("summary"),
                            "current_state": "open"
                        }
                    })
                    
                    # Dispatch alerts
                    if state.alert_dispatcher:
                        incident = {
                            "id": incident_id,
                            "service": anomaly["service"],
                            "created_at": event.ts
                        }
                        
                        # Slack alert
                        if settings.SLACK_WEBHOOK_URL:
                            await state.alert_dispatcher.send_slack(
                                settings.SLACK_WEBHOOK_URL,
                                incident,
                                analysis_data
                            )
                        
                        # PagerDuty alert
                        if settings.PAGERDUTY_API_KEY:
                            await state.alert_dispatcher.send_pagerduty(
                                settings.PAGERDUTY_API_KEY,
                                incident,
                                analysis_data
                            )
                
                # Broadcast analysis complete
                if state.connection_manager:
                    await state.connection_manager.broadcast({
                        "type": MSG_ANALYSIS_COMPLETE,
                        "service": anomaly["service"],
                        "analysis": analysis_data
                    })
                    
            except json.JSONDecodeError:
                logger.error(f"Failed to parse analysis JSON: {full_response[:200]}")
                continue
                
        except asyncio.CancelledError:
            logger.info("Processing loop cancelled")
            break
        except Exception as e:
            logger.error(f"Error in processing loop: {e}")
            await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan context manager."""
    logger.info("Starting up...")
    
    try:
        # 1. Connect Redis
        state.redis = Redis.from_url(settings.REDIS_URL, decode_responses=True)
        await state.redis.ping()
        logger.info("Redis connected")
        
        # 2. Connect Postgres and run SCHEMA_SQL
        state.pg_pool = await asyncpg.create_pool(
            settings.POSTGRES_DSN,
            min_size=5,
            max_size=20
        )
        async with state.pg_pool.acquire() as conn:
            await conn.execute(SCHEMA_SQL)
        logger.info("Postgres connected and schema initialized")
        
        # 3. Initialize all components
        state.baseline_store = BaselineStore(settings.REDIS_URL)
        state.dependency_graph = DependencyGraph()
        state.anomaly_detector = AnomalyDetector(state.baseline_store)
        state.causal_chain_builder = CausalChainBuilder(
            state.dependency_graph,
            state.redis
        )
        state.blast_radius_estimator = BlastRadiusEstimator(state.dependency_graph)
        state.rag_store = RAGStore("./chroma_db")
        state.incident_store = IncidentStore()
        await state.incident_store.setup(state.pg_pool)
        state.metric_store = MetricStore(settings.REDIS_URL)
        state.connection_manager = connection_manager
        state.http_client = httpx.AsyncClient(timeout=30.0)
        state.alert_dispatcher = AlertDispatcher(state.http_client)
        state.stream_router = StreamRouter(state.redis)
        await state.stream_router.setup()
        
        logger.info("All components initialized")
        
        # 4. Set up router dependencies
        set_api_dependencies(
            state.incident_store,
            state.rag_store,
            state.dependency_graph
        )
        set_incident_store(state.incident_store)
        
        # 5. Start processing loop
        state.processing_task = asyncio.create_task(processing_loop())
        logger.info("Processing loop started")
        
        yield
        
    except Exception as e:
        logger.error(f"Startup failed: {e}")
        raise
    
    finally:
        logger.info("Shutting down...")
        
        # Cancel processing loop
        if state.processing_task:
            state.processing_task.cancel()
            try:
                await state.processing_task
            except asyncio.CancelledError:
                pass
        
        # Close components
        if state.http_client:
            await state.http_client.aclose()
        
        if state.baseline_store:
            await state.baseline_store.close()
        
        if state.metric_store:
            await state.metric_store.close()
        
        if state.pg_pool:
            await state.pg_pool.close()
        
        if state.redis:
            await state.redis.close()
        
        logger.info("Shutdown complete")


# Create FastAPI app
app = FastAPI(
    title="Incident Intelligence",
    description="Real-time incident detection and analysis system",
    version="1.0.0",
    lifespan=lifespan
)

# Include routers
app.include_router(api_router)
app.include_router(ws_router)


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)