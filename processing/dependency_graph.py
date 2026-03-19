from collections import deque
from typing import Dict, List, Set, Any


class DependencyGraph:
    """In-memory directed graph for service dependencies."""
    
    def __init__(self):
        # Adjacency list: service -> set of services it calls (downstream)
        self._edges: Dict[str, Set[str]] = {}
        # Reverse adjacency: service -> set of services that call it (upstream)
        self._reverse_edges: Dict[str, Set[str]] = {}
    
    def add_edge(self, from_service: str, to_service: str) -> None:
        """Add a dependency edge (from_service calls to_service)."""
        if from_service not in self._edges:
            self._edges[from_service] = set()
        self._edges[from_service].add(to_service)
        
        # Update reverse edges
        if to_service not in self._reverse_edges:
            self._reverse_edges[to_service] = set()
        self._reverse_edges[to_service].add(from_service)
        
        # Ensure to_service exists in edges dict even if it has no outgoing edges
        if to_service not in self._edges:
            self._edges[to_service] = set()
    
    def get_dependents(self, service: str) -> List[Dict[str, Any]]:
        """BFS to find all downstream services with their depth from source."""
        if service not in self._edges:
            return []
        
        visited: Dict[str, int] = {service: 0}
        queue: deque = deque([(service, 0)])
        result: List[Dict[str, Any]] = []
        
        while queue:
            current, depth = queue.popleft()
            
            # Add to result (skip the source itself)
            if current != service:
                result.append({
                    "service": current,
                    "depth": depth
                })
            
            # Explore downstream
            for neighbor in self._edges.get(current, set()):
                if neighbor not in visited or visited[neighbor] > depth + 1:
                    visited[neighbor] = depth + 1
                    queue.append((neighbor, depth + 1))
        
        # Sort by depth
        result.sort(key=lambda x: x["depth"])
        return result
    
    def get_dependencies(self, service: str) -> List[str]:
        """Return direct upstream services (services that call this one)."""
        return list(self._reverse_edges.get(service, set()))
    
    def load_from_traces(self, spans: List[Dict[str, Any]]) -> None:
        """Build graph from OpenTelemetry spans."""
        for span in spans:
            service = span.get("service")
            parent_service = span.get("parent_service")
            
            if service and parent_service:
                self.add_edge(parent_service, service)
    
    def to_dict(self) -> Dict[str, Any]:
        """Serialize graph to dictionary format."""
        return {
            "edges": {k: list(v) for k, v in self._edges.items()},
            "reverse_edges": {k: list(v) for k, v in self._reverse_edges.items()}
        }
    
    def __contains__(self, service: str) -> bool:
        """Check if service exists in graph."""
        return service in self._edges
    
    def __len__(self) -> int:
        """Return number of services in graph."""
        return len(self._edges)
