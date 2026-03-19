import json
from typing import Dict, Any, List
from openai import AsyncOpenAI
from pydantic import BaseModel

from ingestion.schema import NormalisedEvent


class IncidentSummary(BaseModel):
    title: str
    severity: int
    category: str
    root_cause: str
    affected_services: List[str]
    recommended_actions: List[str]
    summary: str


class LLMCaller:
    """LLM caller using OpenAI's structured outputs for incident summarisation."""
    
    def __init__(self, openai_client: AsyncOpenAI):
        self.openai = openai_client
    
    def _build_prompt(
        self,
        event: NormalisedEvent,
        context: Dict[str, Any],
        similar_incidents: List[Dict[str, Any]]
    ) -> str:
        """Build prompt for incident summarisation."""
        # Build event description
        event_desc = f"""
Event Details:
- Service: {event.service}
- Environment: {event.env}
- Type: {event.type}
- Severity: {event.severity}
- Timestamp: {event.ts}
- Tags: {', '.join(event.tags) if event.tags else 'None'}
- Payload: {json.dumps(event.payload, default=str)}
"""
        
        # Add aggregation context
        context_desc = ""
        if "aggregated" in context:
            agg = context["aggregated"]
            context_desc += f"""
Metrics Context:
- Count: {agg.get('count', 0)}
- Average: {agg.get('avg', 0):.2f}
- EWMA: {agg.get('ewma', 0):.2f}
- Min: {agg.get('min', 0):.2f}
- Max: {agg.get('max', 0):.2f}
"""
        
        # Add anomaly info
        if "anomaly" in context:
            anomaly = context["anomaly"]
            context_desc += f"""
Anomaly Details:
- Type: {anomaly.get('type', 'unknown')}
- Z-Score: {anomaly.get('z_score', 0):.2f}
- Threshold: {anomaly.get('threshold', 0)}
- Expected Value: {anomaly.get('expected', 0):.2f}
- Actual Value: {anomaly.get('value', 0):.2f}
"""
        
        # Add similar incidents
        similar_desc = ""
        if similar_incidents:
            similar_desc = "\nSimilar Past Incidents:\n"
            for inc in similar_incidents[:3]:  # Top 3
                metadata = inc.get("metadata", {})
                similar_desc += f"- {metadata.get('incident_id', 'unknown')}: "
                similar_desc += f"Similarity {inc.get('similarity', 0):.2%}, "
                similar_desc += f"Service: {metadata.get('service', 'unknown')}, "
                similar_desc += f"Severity: {metadata.get('severity', 0)}\n"
        
        return f"""Analyze the following incident event and provide a structured summary.

{event_desc}
{context_desc}
{similar_desc}

Please provide a comprehensive analysis including:
1. A concise title for the incident
2. Severity assessment (0-100 scale)
3. Incident category (e.g., performance, availability, security, configuration)
4. Root cause hypothesis
5. List of affected services
6. Recommended immediate actions
7. Executive summary (2-3 sentences)
"""
    
    async def summarise(
        self,
        event: NormalisedEvent,
        context: Dict[str, Any],
        similar_incidents: List[Dict[str, Any]]
    ) -> IncidentSummary:
        """Generate incident summary using structured outputs."""
        prompt = self._build_prompt(event, context, similar_incidents)
        
        response = await self.openai.beta.chat.completions.parse(
            model="gpt-4o-2024-08-06",
            messages=[
                {
                    "role": "system",
                    "content": "You are an expert SRE (Site Reliability Engineer) analyst specializing in incident analysis and root cause determination."
                },
                {
                    "role": "user",
                    "content": prompt
                }
            ],
            response_format=IncidentSummary
        )
        
        return response.choices[0].message.parsed
