import json
from datetime import datetime
from typing import Dict, Any, List, Optional
import asyncpg
from ingestion.schema import NormalisedEvent


class EventStore:
    """PostgreSQL-backed event store for incident events."""
    
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: Optional[asyncpg.Pool] = None
    
    async def setup(self) -> None:
        """Create connection pool and ensure table exists."""
        self.pool = await asyncpg.create_pool(self.dsn)
        
        async with self.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id UUID PRIMARY KEY,
                    ts BIGINT NOT NULL,
                    service VARCHAR(255) NOT NULL,
                    env VARCHAR(50) DEFAULT 'prod',
                    type VARCHAR(50) NOT NULL,
                    severity INTEGER CHECK (severity >= 0 AND severity <= 100),
                    payload JSONB NOT NULL,
                    tags TEXT[] DEFAULT '{}',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create indexes for common queries
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_ts 
                ON events(ts DESC)
            """)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_service 
                ON events(service)
            """)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_type 
                ON events(type)
            """)
    
    async def insert(self, event: NormalisedEvent) -> None:
        """Insert a single event into the database."""
        if not self.pool:
            raise RuntimeError("EventStore not initialised. Call setup() first.")
        
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO events (id, ts, service, env, type, severity, payload, tags)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                """,
                event.id,
                event.ts,
                event.service,
                event.env,
                event.type,
                event.severity,
                json.dumps(event.payload),
                event.tags
            )
    
    async def insert_batch(self, events: List[NormalisedEvent]) -> None:
        """Insert multiple events in a batch."""
        if not self.pool:
            raise RuntimeError("EventStore not initialised. Call setup() first.")
        
        async with self.pool.acquire() as conn:
            # Use executemany for batch insert
            await conn.executemany(
                """
                INSERT INTO events (id, ts, service, env, type, severity, payload, tags)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                """,
                [
                    (
                        e.id,
                        e.ts,
                        e.service,
                        e.env,
                        e.type,
                        e.severity,
                        json.dumps(e.payload),
                        e.tags
                    )
                    for e in events
                ]
            )
    
    async def get_recent(
        self,
        service: Optional[str] = None,
        event_type: Optional[str] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Get recent events with optional filtering."""
        if not self.pool:
            raise RuntimeError("EventStore not initialised. Call setup() first.")
        
        async with self.pool.acquire() as conn:
            where_clauses = []
            params = []
            
            if service:
                where_clauses.append("service = $1")
                params.append(service)
            
            if event_type:
                where_clauses.append(f"type = ${len(params) + 1}")
                params.append(event_type)
            
            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""
            
            query = f"""
                SELECT id, ts, service, env, type, severity, payload, tags, created_at
                FROM events
                {where_sql}
                ORDER BY ts DESC
                LIMIT ${len(params) + 1}
            """
            params.append(limit)
            
            rows = await conn.fetch(query, *params)
            
            return [
                {
                    "id": str(row["id"]),
                    "ts": row["ts"],
                    "service": row["service"],
                    "env": row["env"],
                    "type": row["type"],
                    "severity": row["severity"],
                    "payload": row["payload"],
                    "tags": row["tags"],
                    "created_at": row["created_at"]
                }
                for row in rows
            ]
    
    async def get_by_id(self, event_id: str) -> Optional[Dict[str, Any]]:
        """Get a single event by ID."""
        if not self.pool:
            raise RuntimeError("EventStore not initialised. Call setup() first.")
        
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, ts, service, env, type, severity, payload, tags, created_at
                FROM events
                WHERE id = $1
                """,
                event_id
            )
            
            if row:
                return {
                    "id": str(row["id"]),
                    "ts": row["ts"],
                    "service": row["service"],
                    "env": row["env"],
                    "type": row["type"],
                    "severity": row["severity"],
                    "payload": row["payload"],
                    "tags": row["tags"],
                    "created_at": row["created_at"]
                }
            return None
    
    async def close(self) -> None:
        """Close the connection pool."""
        if self.pool:
            await self.pool.close()
            self.pool = None
