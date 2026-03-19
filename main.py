import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from openai import AsyncOpenAI
from redis.asyncio import Redis
import chromadb
from chromadb.api.async_api import AsyncClientAPI
import asyncpg

from config.settings import settings
from ingestion.schema import NormalisedEvent
from ingestion.stream_router import StreamRouter
from processing.aggregator import SlidingWindowAggregator
from processing.anomaly_detector import AnomalyDetector
from processing.context_engine import ContextEngine
from ai.llm_caller import LLMCaller
from storage.event_store import EventStore
from storage.cache import Cache
from output.alert_notifier import AlertNotifier


# Global state
openai_client: AsyncOpenAI = None
chroma_client: AsyncClientAPI = None
event_store: EventStore = None
cache: Cache = None
stream_router: StreamRouter = None
aggregator: SlidingWindowAggregator = None
anomaly_detector: AnomalyDetector = None
context_engine: ContextEngine = None
llm_caller: LLMCaller = None
alert_notifier: AlertNotifier = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan context manager."""
    global openai_client, chroma_client, event_store, cache, stream_router
    global aggregator, anomaly_detector, context_engine, llm_caller, alert_notifier
    
    # Startup
    openai_client = AsyncOpenAI(api_key=settings.OPENAI_API_KEY)
    chroma_client = await chromadb.AsyncHttpClient()
    
    event_store = EventStore(settings.POSTGRES_DSN)
    await event_store.setup()
    
    cache = Cache(settings.REDIS_URL)
    
    stream_router = StreamRouter(settings.REDIS_URL)
    await stream_router.setup()
    
    aggregator = SlidingWindowAggregator()
    anomaly_detector = AnomalyDetector()
    context_engine = ContextEngine(openai_client, chroma_client)
    await context_engine.setup()
    
    llm_caller = LLMCaller(openai_client)
    
    alert_notifier = AlertNotifier()
    
    # Start background task
    processor_task = asyncio.create_task(event_processor())
    
    yield
    
    # Shutdown
    processor_task.cancel()
    try:
        await processor_task
    except asyncio.CancelledError:
        pass
    
    await event_store.close()
    await cache.close()
    await chroma_client.close()


app = FastAPI(
    title="Incident Intelligence",
    description="Real-time incident detection and analysis platform",
    version="0.1.0",
    lifespan=lifespan
)


async def event_processor():
    """Background task to process events from Redis stream."""
    while True:
        try:
            events = await stream_router.consume(
                group="processor_group",
                consumer="processor_1",
                count=10
            )
            
            for event in events:
                await process_event(event)
                
        except Exception as e:
            await asyncio.sleep(1)


async def process_event(event: NormalisedEvent) -> None:
    """Process a single event through the pipeline."""
    # Store in Postgres
    await event_store.insert(event)
    
    # Update aggregator
    aggregator.ingest(event)
    aggregated_context = aggregator.snapshot()
    
    # Check for anomalies
    anomaly = anomaly_detector.ingest(event)
    
    # Build context
    context = {
        "aggregated": aggregated_context.get(f"{event.service}:{event.payload.get('__name__', 'unknown')}", {})
    }
    
    if anomaly:
        context["anomaly"] = anomaly
        
        # Get similar incidents
        similar = await context_engine.retrieve_similar(event, n_results=5)
        
        # Generate summary with LLM
        summary = await llm_caller.summarise(event, context, similar)
        
        # Store context
        incident_id = str(event.id)
        await context_engine.store(event, context, incident_id)
        
        # Notify
        await alert_notifier.notify(
            event,
            summary=summary.model_dump(),
            destinations=["slack", "pagerduty"]
        )


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy"}


@app.websocket("/ws/events")
async def websocket_events(websocket: WebSocket):
    """WebSocket endpoint for streaming events to frontend."""
    await websocket.accept()
    
    try:
        while True:
            # Receive message from frontend (filter parameters, etc.)
            message = await websocket.receive_json()
            service = message.get("service")
            
            # Get recent events from store
            events = await event_store.get_recent(
                service=service,
                limit=50
            )
            
            # Send events
            await websocket.send_json({
                "type": "events",
                "data": events
            })
            
            # Wait a bit before next poll
            await asyncio.sleep(1)
            
    except WebSocketDisconnect:
        pass


# Import and include webhook router
from ingestion import webhook_receiver
app.include_router(webhook_receiver.router)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)