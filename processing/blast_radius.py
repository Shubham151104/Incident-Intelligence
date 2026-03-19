from typing import Dict, List, Any

from processing.dependency_graph import DependencyGraph


class BlastRadiusEstimator:
    """Estimates blast radius of a failing service using dependency graph."""
    
    def __init__(self, dependency_graph: DependencyGraph):
        self.graph = dependency_graph
    
    def estimate(self, failing_service: str) -> List[Dict[str, Any]]:
        """Estimate blast radius of a failing service."""
        # Get all downstream dependents with their depths
        dependents = self.graph.get_dependents(failing_service)
        
        if not dependents:
            return []
        
        # Calculate risk for each dependent
        results = []
        
        for dependent in dependents:
            service = dependent["service"]
            depth = dependent["depth"]
            
            # Compute risk score: 1.0 * 0.7^depth
            risk = round((0.7 ** depth), 2)
            
            # Build human-readable reason
            if depth == 1:
                reason = f"Direct dependency of {failing_service}"
            elif depth == 2:
                reason = f"Called by services that depend on {failing_service}"
            else:
                reason = f"{depth} hops away from {failing_service}"
            
            results.append({
                "service": service,
                "risk": risk,
                "depth": depth,
                "reason": reason
            })
        
        # Sort by risk descending
        results.sort(key=lambda x: x["risk"], reverse=True)
        
        return results
