import json
import time
from typing import Dict, List, Any


def assemble_context(
    anomaly: Dict[str, Any],
    causal_chain: List[Dict[str, Any]],
    blast_radius: List[Dict[str, Any]],
    similar_incidents: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Assemble context data for incident analysis."""
    return {
        "anomaly": anomaly,
        "causal_chain": causal_chain[:5],  # Top 5 only
        "blast_radius": blast_radius[:5],  # Top 5 only
        "similar_incidents": similar_incidents[:3],  # Top 3 only
        "assembled_at": int(time.time() * 1000)
    }


def to_prompt_string(context: Dict[str, Any]) -> str:
    """Convert context dict to formatted JSON string for OpenAI."""
    return json.dumps(context, indent=2)
