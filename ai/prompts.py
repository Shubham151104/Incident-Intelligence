from typing import Literal, List, Optional
from pydantic import BaseModel, Field


SYSTEM_PROMPT = """You are a senior SRE incident analyst. Your task is to analyze incident data and provide structured analysis.

CRITICAL RULES:
1. ALWAYS respond with valid JSON only — no markdown code blocks, no preamble, no explanation before or after the JSON
2. NEVER guess — if a field value is unknown or uncertain, use null
3. Be concise in summary fields — maximum 2 sentences per summary field
4. Reason from the causal chain first — analyze upstream events before assigning root cause
5. Base severity on actual impact shown in the data, not theoretical maximums
6. Consider blast radius when determining incident scope and escalation paths"""


class RunbookStep(BaseModel):
    """A single step in the incident response runbook."""
    action: str
    owner: str
    priority: int = Field(ge=1, le=3)


class IncidentAnalysis(BaseModel):
    """Structured output from LLM incident analysis."""
    severity: Literal["SEV-1", "SEV-2", "SEV-3"]
    confidence: float = Field(ge=0, le=1)
    summary: str
    root_cause: str
    immediate_steps: List[RunbookStep]
    rollback_plan: str
    escalate_to: Optional[str] = None


__all__ = ["SYSTEM_PROMPT", "RunbookStep", "IncidentAnalysis"]
