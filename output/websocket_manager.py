from typing import Set, Dict, Any
from fastapi import WebSocket


MSG_INCIDENT_NEW = "incident_new"
MSG_ANALYSIS_TOKEN = "analysis_token"
MSG_ANALYSIS_COMPLETE = "analysis_complete"
MSG_INCIDENT_RESOLVED = "incident_resolved"


class ConnectionManager:
    """Manages active WebSocket connections for real-time incident updates."""
    
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
    
    async def connect(self, ws: WebSocket) -> None:
        """Accept and store a new WebSocket connection."""
        await ws.accept()
        self.active_connections.add(ws)
    
    async def disconnect(self, ws: WebSocket) -> None:
        """Remove a WebSocket connection."""
        self.active_connections.discard(ws)
    
    async def broadcast(self, message: Dict[str, Any]) -> None:
        """Send JSON message to all connected clients, removing any that error."""
        disconnected = []
        
        for ws in list(self.active_connections):
            try:
                await ws.send_json(message)
            except Exception:
                disconnected.append(ws)
        
        # Remove any connections that raised an error
        for ws in disconnected:
            self.active_connections.discard(ws)
    
    async def send_to(self, ws: WebSocket, message: Dict[str, Any]) -> None:
        """Send JSON message to a specific WebSocket client."""
        if ws in self.active_connections:
            await ws.send_json(message)


__all__ = [
    "ConnectionManager",
    "MSG_INCIDENT_NEW",
    "MSG_ANALYSIS_TOKEN",
    "MSG_ANALYSIS_COMPLETE",
    "MSG_INCIDENT_RESOLVED"
]
