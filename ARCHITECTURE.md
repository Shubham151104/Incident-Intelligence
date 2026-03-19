# incident-intel — architecture reference

## What this system does

A real-time incident intelligence console. It ingests signals from live 
systems (logs, metrics, traces, webhook alerts), detects anomalies 
statistically, traces their cause through the service dependency graph, 
estimates downstream blast radius, and uses GPT-4 to generate a structured 
analysis and runbook — all streaming live to a terminal-style UI.

## Core design decisions and why

### Deterministic processing before AI
The anomaly detector, causal chain builder, and blast radius estimator all 
run before any AI call. The AI receives structured findings, not raw logs. 
This makes the AI faster (fewer tokens), cheaper, and more accurate. It also 
means the system still detects anomalies even if OpenAI is down.

### Event sourcing for incidents
The incidents table is append-only. Every state change (detected → analysed 
→ acknowledged → resolved) is a new row. We never UPDATE. This gives us a 
full audit trail, enables MTTR calculation, and makes the data safe to query 
from multiple consumers without locking concerns.

### Three separate storage backends
Redis TSDB — optimised for time-range scans on float metric values with TTL.
ChromaDB — optimised for approximate nearest-neighbour search on embeddings.
Postgres — optimised for relational queries, ACID guarantees, audit history.
Using one database for all three would mean compromising on all three.

### RAG feedback loop
Every resolved incident is embedded and stored in ChromaDB. When a new 
incident fires, similar past incidents are retrieved and injected into the 
GPT-4 prompt as examples. The system gets smarter with every incident 
resolved. This is the feature that makes it feel production-grade rather 
than a demo.

### Streaming AI output
GPT-4 streams tokens via SSE. The WebSocket layer broadcasts each token to 
connected clients. The terminal UI appends tokens as they arrive. This means 
the analyst sees the AI reasoning appear in real time rather than waiting 
10-15 seconds for a complete response. Critical for incident response speed.

### Dependency injection throughout
Every external service (Redis, Postgres, OpenAI, ChromaDB) is passed into 
classes via constructor, never instantiated inside functions. This makes 
every component independently testable with mocks and makes the system 
easy to reconfigure without touching business logic.

## Data flow — what happens when an anomaly fires

1. A metric event arrives via log reader, metric scraper, or webhook
2. StreamRouter publishes it to Redis Streams (events:raw)
3. Processing loop consumes it via XREADGROUP
4. AnomalyDetector checks it against the EWMA baseline
5. If z_score > threshold: anomaly dict is emitted
6. CausalChainBuilder queries the past 10 minutes for correlated events
7. BlastRadiusEstimator BFS-traverses the dependency graph
8. ContextAssembler packages all three into a structured prompt
9. RAGStore retrieves the 3 most similar past incidents
10. ReasoningEngine streams GPT-4 response token by token
11. Each token is broadcast via WebSocket to the terminal UI
12. When stream completes, OutputClassifier validates JSON schema
13. IncidentStore writes to Postgres (append-only)
14. AlertDispatcher fires Slack/PagerDuty if SEV-1 or SEV-2
15. RAGStore embeds and stores the incident for future retrieval

## Key interfaces between layers

NormalisedEvent (ingestion/schema.py)
→ The contract between ingestion and processing.
→ Every event entering the system becomes this shape first.

AnomalyDict (processing/anomaly_detector.py)
→ Output of AnomalyDetector.check()
→ Input to CausalChainBuilder and BlastRadiusEstimator.
→ Fields: service, metric, current_value, baseline_ewma, z_score, severity, timestamp

IncidentContext (ai/context_assembler.py)
→ Output of assemble_context()
→ The only thing the AI layer ever receives from the processing layer.
→ Contains: anomaly, causal_chain, blast_radius, similar_incidents

IncidentAnalysis (ai/prompts.py)
→ The validated Pydantic model every AI response must conform to.
→ If GPT-4 returns malformed JSON, it is retried — never passed downstream raw.

## What to build first and why

Build in strict layer order: ingestion → processing → ai → storage → output.

The reason is dependency direction. Processing depends on ingestion's 
NormalisedEvent. AI depends on processing's anomaly output. Output depends 
on everything. If you build out of order you will write interfaces that 
conflict and spend hours reconciling them.

The exception is storage — build MetricStore and IncidentStore early 
(after ingestion) because both processing and AI need to write to them.

## Failure modes and how they're handled

OpenAI unavailable → anomaly detection and causal chaining still work.
Analysis is queued for retry. Terminal shows "analysis pending".

Redis unavailable → ingestion fails gracefully, logs the error, retries 
with exponential backoff. No data is lost from webhook sources (they return 
503 and the sender retries).

Postgres unavailable → incidents are held in memory and written when 
connection recovers. Max 100 incidents buffered.

ChromaDB unavailable → RAG retrieval is skipped. AI still runs without 
historical context. No system-wide failure.

Malformed AI response → retried once with explicit JSON instruction. 
If second attempt fails, a fallback IncidentAnalysis with confidence=0 
and null fields is stored. Never crashes the pipeline.

## Interview talking points

The z_score anomaly detection shows you understand statistics, not just 
thresholds. Explain EWMA alpha as a dial between stability and 
responsiveness.

The append-only Postgres design shows you understand event sourcing and 
why audit trails matter in production systems.

The three-database choice shows you understand access patterns and 
trade-offs, not just "use Postgres for everything."

The RAG loop shows you understand how to make AI systems improve over 
time rather than being static.

The dependency injection throughout shows you understand testability 
and separation of concerns.