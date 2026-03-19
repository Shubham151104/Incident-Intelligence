from typing import Dict, List, Any, Optional
from fastapi import APIRouter, HTTPException, Query, Body
from pydantic import BaseModel

from storage.incident_store import IncidentStore
from ai.rag_store import RAGStore
from processing.dependency_graph import DependencyGraph


router = APIRouter(prefix="/api/v1", tags=["incidents"])


class AcknowledgeRequest(BaseModel):
    actor: str


class ResolveRequest(BaseModel):
    actor: str
    resolution_notes: str


# These will be injected via dependency injection in the main app
incident_store: Optional[IncidentStore] = None
rag_store: Optional[RAGStore] = None
dependency_graph: Optional[DependencyGraph] = None


def set_dependencies(
    inc_store: IncidentStore,
    r_store: RAGStore,
    dep_graph: DependencyGraph
) -> None:
    """Set the global dependencies for the router."""
    global incident_store, rag_store, dependency_graph
    incident_store = inc_store
    rag_store = r_store
    dependency_graph = dep_graph


@router.get("/incidents")
async def list_incidents(
    service: Optional[str] = Query(None, description="Filter by service name"),
    severity: Optional[str] = Query(None, description="Filter by severity"),
    limit: int = Query(20, ge=1, le=100, description="Maximum number of incidents")
) -> List[Dict[str, Any]]:
    """List incidents with optional filters."""
    if not incident_store:
        raise HTTPException(status_code=503, detail="Incident store not available")
    
    incidents = await incident_store.list_incidents(
        service=service,
        severity=severity,
        limit=limit
    )
    
    return incidents


@router.get("/incidents/{incident_id}")
async def get_incident(incident_id: str) -> Dict[str, Any]:
    """Get incident with full history."""
    if not incident_store:
        raise HTTPException(status_code=503, detail="Incident store not available")
    
    try:
        incident = await incident_store.get_incident(incident_id)
        return incident
    except ValueError:
        raise HTTPException(status_code=404, detail="Incident not found")


@router.post("/incidents/{incident_id}/acknowledge")
async def acknowledge_incident(
    incident_id: str,
    request: AcknowledgeRequest
) -> Dict[str, str]:
    """Acknowledge an incident."""
    if not incident_store:
        raise HTTPException(status_code=503, detail="Incident store not available")
    
    try:
        await incident_store.update_state(
            incident_id=incident_id,
            state="acknowledged",
            actor=request.actor
        )
        return {"message": "Incident acknowledged"}
    except ValueError:
        raise HTTPException(status_code=404, detail="Incident not found")


@router.post("/incidents/{incident_id}/resolve")
async def resolve_incident(
    incident_id: str,
    request: ResolveRequest
) -> Dict[str, str]:
    """Resolve an incident and store for future retrieval."""
    if not incident_store:
        raise HTTPException(status_code=503, detail="Incident store not available")
    
    try:
        # Get incident data before resolution
        incident_data = await incident_store.get_incident(incident_id)
        
        # Update state
        await incident_store.update_state(
            incident_id=incident_id,
            state="resolved",
            actor=request.actor
        )
        
        # Store in RAG for future retrieval
        if rag_store:
            try:
                await rag_store.store_incident(
                    incident_id=incident_id,
                    context=incident_data["incident"],
                    analysis=incident_data["incident"].get("analysis", {})
                )
            except Exception:
                # Don't fail the resolution if RAG storage fails
                pass
        
        return {"message": "Incident resolved"}
        
    except ValueError:
        raise HTTPException(status_code=404, detail="Incident not found")


@router.get("/graph")
async def get_dependency_graph() -> Dict[str, Any]:
    """Get the current dependency graph as JSON."""
    if not dependency_graph:
        raise HTTPException(status_code=503, detail="Dependency graph not available")
    
    return dependency_graph.to_dict()


__all__ = ["router", "set_dependencies"]
