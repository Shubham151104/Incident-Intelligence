import json
from typing import Optional, Dict, Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from output.websocket_manager import ConnectionManager, MSG_INCIDENT_NEW
from storage.incident_store import IncidentStore


router = APIRouter(prefix="/ws", tags=["websocket"])

connection_manager = ConnectionManager()
incident_store: Optional[IncidentStore] = None


def set_incident_store(store: IncidentStore) -> None:
    """Set the incident store for the WebSocket router."""
    global incident_store
    incident_store = store


@router.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    """WebSocket endpoint for real-time incident updates."""
    await connection_manager.connect(ws)
    
    try:
        # Send last 10 unresolved incidents on connect
        if incident_store:
            try:
                # Query for recent incidents and filter by state
                recent = await incident_store.list_incidents(limit=50)
                unresolved = [
                    inc for inc in recent
                    if inc.get("current_state") not in ("resolved", "closed")
                ][:10]
                
                for inc in unresolved:
                    await connection_manager.send_to(ws, {
                        "type": MSG_INCIDENT_NEW,
                        "incident": inc
                    })
            except Exception:
                # If query fails, continue without pre-population
                pass
        
        # Keep connection open and listen for client messages
        while True:
            message = await ws.receive_text()
            
            try:
                data: Dict[str, Any] = json.loads(message)
                action = data.get("action")
                incident_id = data.get("incident_id")
                actor = data.get("actor", "unknown")
                
                if not incident_store or not incident_id:
                    continue
                
                if action == "acknowledge":
                    await incident_store.update_state(
                        incident_id=incident_id,
                        state="acknowledged",
                        actor=actor
                    )
                elif action == "resolve":
                    await incident_store.update_state(
                        incident_id=incident_id,
                        state="resolved",
                        actor=actor
                    )
                    
            except json.JSONDecodeError:
                # Invalid JSON, ignore
                pass
            except Exception:
                # Action processing failed, continue listening
                pass
                
    except WebSocketDisconnect:
        # Clean up on disconnect
        await connection_manager.disconnect(ws)


__all__ = ["router", "connection_manager", "set_incident_store"]
