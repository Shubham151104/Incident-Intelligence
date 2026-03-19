import uuid
from typing import Dict, List, Any, Optional

import asyncpg


SCHEMA_SQL = """
-- Incidents table (immutable after creation)
CREATE TABLE IF NOT EXISTS incidents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service VARCHAR(255) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    analysis JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Incident events table (event sourcing for state changes)
CREATE TABLE IF NOT EXISTS incident_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    event_type VARCHAR(50) NOT NULL,  -- 'state_change', 'note', 'escalation', etc.
    event_data JSONB NOT NULL,
    actor VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_incidents_service ON incidents(service);
CREATE INDEX IF NOT EXISTS idx_incidents_severity ON incidents(severity);
CREATE INDEX IF NOT EXISTS idx_incidents_created_at ON incidents(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_incident_events_incident_id ON incident_events(incident_id);
CREATE INDEX IF NOT EXISTS idx_incident_events_created_at ON incident_events(created_at DESC);
"""


class IncidentStore:
    """PostgreSQL-backed incident storage with event sourcing."""
    
    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
    
    async def setup(self, pool: asyncpg.Pool) -> None:
        """Store the asyncpg connection pool."""
        self.pool = pool
    
    async def create_incident(
        self,
        service: str,
        severity: str,
        analysis: Dict[str, Any]
    ) -> str:
        """Create a new incident and return the generated UUID."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        async with self.pool.acquire() as conn:
            incident_id = await conn.fetchval(
                """
                INSERT INTO incidents (service, severity, analysis)
                VALUES ($1, $2, $3)
                RETURNING id
                """,
                service,
                severity,
                analysis
            )
            
            # Add initial state change event
            await self._add_event(
                incident_id,
                "state_change",
                {"new_state": "open", "previous_state": None},
                "system"
            )
            
            return str(incident_id)
    
    async def update_state(
        self,
        incident_id: str,
        state: str,
        actor: str
    ) -> None:
        """Update incident state by adding an event (never UPDATE incidents table)."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        # Get current state
        current_state = await self._get_current_state(incident_id)
        
        # Add state change event
        await self._add_event(
            incident_id,
            "state_change",
            {"new_state": state, "previous_state": current_state},
            actor
        )
    
    async def get_incident(self, incident_id: str) -> Dict[str, Any]:
        """Get incident with full event history."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        async with self.pool.acquire() as conn:
            # Get incident details
            incident = await conn.fetchrow(
                """
                SELECT id, service, severity, analysis, created_at, updated_at
                FROM incidents
                WHERE id = $1
                """,
                incident_id
            )
            
            if not incident:
                raise ValueError(f"Incident {incident_id} not found")
            
            # Get all events
            events = await conn.fetch(
                """
                SELECT id, event_type, event_data, actor, created_at
                FROM incident_events
                WHERE incident_id = $1
                ORDER BY created_at ASC
                """,
                incident_id
            )
            
            return {
                "incident": dict(incident),
                "events": [dict(event) for event in events],
                "current_state": await self._get_current_state(incident_id)
            }
    
    async def list_incidents(
        self,
        service: Optional[str] = None,
        severity: Optional[str] = None,
        limit: int = 20
    ) -> List[Dict[str, Any]]:
        """List incidents with optional filters."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        # Build query with filters
        conditions = []
        params = []
        param_idx = 1
        
        if service:
            conditions.append(f"service = ${param_idx}")
            params.append(service)
            param_idx += 1
        
        if severity:
            conditions.append(f"severity = ${param_idx}")
            params.append(severity)
            param_idx += 1
        
        where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""
        
        async with self.pool.acquire() as conn:
            incidents = await conn.fetch(
                f"""
                SELECT id, service, severity, created_at, updated_at
                FROM incidents
                {where_clause}
                ORDER BY created_at DESC
                LIMIT ${param_idx}
                """,
                *params,
                limit
            )
            
            # Get current states for each incident
            result = []
            for incident in incidents:
                incident_dict = dict(incident)
                incident_dict["current_state"] = await self._get_current_state(
                    str(incident["id"])
                )
                result.append(incident_dict)
            
            return result
    
    async def _add_event(
        self,
        incident_id: str,
        event_type: str,
        event_data: Dict[str, Any],
        actor: str
    ) -> None:
        """Add an event to the incident events table."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO incident_events (incident_id, event_type, event_data, actor)
                VALUES ($1, $2, $3, $4)
                """,
                incident_id,
                event_type,
                event_data,
                actor
            )
    
    async def _get_current_state(self, incident_id: str) -> Optional[str]:
        """Get current state from the latest state change event."""
        if not self.pool:
            raise RuntimeError("IncidentStore not initialized - call setup() first")
        
        async with self.pool.acquire() as conn:
            latest_state = await conn.fetchval(
                """
                SELECT event_data->>'new_state'
                FROM incident_events
                WHERE incident_id = $1 AND event_type = 'state_change'
                ORDER BY created_at DESC
                LIMIT 1
                """,
                incident_id
            )
            return latest_state
