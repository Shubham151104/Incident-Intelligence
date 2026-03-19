import json
import logging
from typing import Dict, Any

import httpx


logger = logging.getLogger(__name__)


class AlertDispatcher:
    """Dispatches incident alerts to external systems like Slack and PagerDuty."""
    
    def __init__(self, http_client: httpx.AsyncClient):
        self.http_client = http_client
    
    async def send_slack(
        self,
        webhook_url: str,
        incident: Dict[str, Any],
        analysis: Dict[str, Any]
    ) -> None:
        """Send Slack Block Kit message via webhook."""
        try:
            service = incident.get("service", "unknown")
            severity = analysis.get("severity", "SEV-3")
            summary = analysis.get("summary", "No summary available")
            
            # Map severity to color
            severity_colors = {
                "SEV-1": "#ff0000",  # Red
                "SEV-2": "#ff6600",  # Orange
                "SEV-3": "#ffaa00",  # Yellow
            }
            color = severity_colors.get(severity, "#ffaa00")
            
            # Create Slack Block Kit message
            payload = {
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": f"🚨 Incident Alert: {service}"
                        }
                    },
                    {
                        "type": "section",
                        "fields": [
                            {
                                "type": "mrkdwn",
                                "text": f"*Severity:* {severity}"
                            }
                        ]
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Summary:* {summary}"
                        }
                    },
                    {
                        "type": "divider"
                    },
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "text": {
                                    "type": "plain_text",
                                    "text": "View in Console"
                                },
                                "url": "https://console.example.com/incidents",
                                "style": "primary"
                            }
                        ]
                    }
                ],
                "attachments": [
                    {
                        "color": color,
                        "fields": [
                            {
                                "title": "Root Cause",
                                "value": analysis.get("root_cause", "Unknown"),
                                "short": False
                            },
                            {
                                "title": "Confidence",
                                "value": f"{analysis.get('confidence', 0):.1%}",
                                "short": True
                            }
                        ]
                    }
                ]
            }
            
            # Send to Slack webhook
            response = await self.http_client.post(
                webhook_url,
                json=payload,
                timeout=10.0
            )
            response.raise_for_status()
            
            logger.info(f"Slack alert sent for incident {incident.get('id')}")
            
        except Exception as e:
            logger.error(f"Failed to send Slack alert: {e}")
            # Fire-and-forget - never raise
    
    async def send_pagerduty(
        self,
        api_key: str,
        incident: Dict[str, Any],
        analysis: Dict[str, Any]
    ) -> None:
        """Create PagerDuty incident via Events API v2."""
        try:
            service = incident.get("service", "unknown")
            summary = analysis.get("summary", "No summary available")
            
            # Map severity to PagerDuty severity
            severity_mapping = {
                "SEV-1": "critical",
                "SEV-2": "error", 
                "SEV-3": "warning"
            }
            pd_severity = severity_mapping.get(analysis.get("severity", "SEV-3"), "warning")
            
            # Create PagerDuty payload
            payload = {
                "routing_key": api_key,
                "event_action": "trigger",
                "payload": {
                    "summary": f"Incident: {service} - {summary}",
                    "source": service,
                    "severity": pd_severity,
                    "timestamp": incident.get("created_at"),
                    "component": "incident-intelligence",
                    "group": "operations",
                    "class": "incident",
                    "custom_details": {
                        "incident_id": incident.get("id"),
                        "service": service,
                        "severity": analysis.get("severity"),
                        "root_cause": analysis.get("root_cause"),
                        "confidence": analysis.get("confidence"),
                        "immediate_steps": analysis.get("immediate_steps", []),
                        "rollback_plan": analysis.get("rollback_plan"),
                        "escalate_to": analysis.get("escalate_to")
                    }
                }
            }
            
            # Send to PagerDuty Events API v2
            response = await self.http_client.post(
                "https://events.pagerduty.com/v2/enqueue",
                json=payload,
                timeout=10.0
            )
            response.raise_for_status()
            
            logger.info(f"PagerDuty alert sent for incident {incident.get('id')}")
            
        except Exception as e:
            logger.error(f"Failed to send PagerDuty alert: {e}")
            # Fire-and-forget - never raise
