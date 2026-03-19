from typing import Dict, List, Any, Optional
from pydantic import BaseModel

from ai.llm_caller import LLMCaller
from processing.context_engine import ContextEngine
from processing.causal_chain import CausalChainBuilder
from processing.blast_radius import BlastRadiusEstimator


class IncidentAnalysisResult(BaseModel):
    """Structured output for incident analysis."""
    title: str
    severity: int
    category: str
    root_cause: str
    affected_services: List[str]
    recommended_actions: List[str]
    summary: str


class IncidentAnalyzer:
    """Orchestrates incident analysis using LLM with causal chain and blast radius."""
    
    def __init__(
        self,
        llm_caller: LLMCaller,
        context_engine: ContextEngine,
        causal_chain_builder: CausalChainBuilder,
        blast_radius_estimator: BlastRadiusEstimator
    ):
        self.llm = llm_caller
        self.context = context_engine
        self.chain_builder = causal_chain_builder
        self.blast_estimator = blast_radius_estimator
    
    async def analyze(self, anomaly: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze an anomaly with full context."""
        service = anomaly.get("service", "unknown")
        metric = anomaly.get("metric", "unknown")
        
        # Get similar incidents from context
        similar_incidents = await self._get_similar_incidents(anomaly)
        
        # Build causal chain
        causal_chain = await self.chain_builder.build_chain(anomaly, window_minutes=10)
        
        # Estimate blast radius
        blast_radius = self.blast_estimator.estimate(service)
        
        # Create a synthetic NormalisedEvent for LLM call
        from ingestion.schema import NormalisedEvent
        event = NormalisedEvent(
            ts=anomaly.get("timestamp", 0),
            service=service,
            type="metric",
            severity=anomaly.get("severity", 50),
            payload={
                "__name__": metric,
                "value": anomaly.get("current_value", 0),
                "z_score": anomaly.get("z_score", 0),
                "baseline_ewma": anomaly.get("baseline_ewma", 0)
            }
        )
        
        # Build context dict for LLM
        context = {
            "anomaly": anomaly,
            "causal_chain": causal_chain,
            "blast_radius": blast_radius,
            "similar_incidents": similar_incidents
        }
        
        # Call LLM for analysis
        llm_result = await self.llm.summarise(event, context, similar_incidents)
        
        # Combine LLM result with our computed context
        result = {
            **llm_result.model_dump(),
            "causal_chain": causal_chain,
            "blast_radius": blast_radius,
            "similar_incidents": similar_incidents,
            "detected_anomaly": anomaly
        }
        
        return result
    
    async def _get_similar_incidents(
        self,
        anomaly: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Get similar past incidents from context engine."""
        from ingestion.schema import NormalisedEvent
        
        # Create synthetic event for similarity search
        event = NormalisedEvent(
            ts=anomaly.get("timestamp", 0),
            service=anomaly.get("service", "unknown"),
            type="metric",
            severity=anomaly.get("severity", 50),
            payload={
                "__name__": anomaly.get("metric", "unknown"),
                "value": anomaly.get("current_value", 0)
            }
        )
        
        try:
            similar = await self.context.retrieve_similar(event, n_results=5)
            return similar
        except Exception:
            return []
