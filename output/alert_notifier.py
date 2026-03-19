import json
from typing import Dict, Any, Optional
import httpx
from ingestion.schema import NormalisedEvent


class AlertNotifier:
    """Sends alert notifications to configured targets (Slack, PagerDuty)."""
    
    def __init__(self, slack_webhook_url: Optional[str] = None, pagerduty_key: Optional[str] = None):
        self.slack_webhook_url = slack_webhook_url
        self.pagerduty_key = pagerduty_key
        self.http_client = httpx.AsyncClient(timeout=30.0)
    
    async def notify(
        self,
        event: NormalisedEvent,
        summary: Optional[Dict[str, Any]] = None,
        destinations: list[str] = None
    ) -> Dict[str, Any]:
        """Send notifications to configured destinations."""
        if destinations is None:
            destinations = []
        
        results = {
            "slack": False,
            "pagerduty": False,
            "errors": []
        }
        
        for dest in destinations:
            try:
                if dest == "slack":
                    if not self.slack_webhook_url:
                        results["errors"].append("Slack webhook URL not configured")
                        continue
                    await self._send_slack(event, summary)
                    results["slack"] = True
                    
                elif dest == "pagerduty":
                    if not self.pagerduty_key:
                        results["errors"].append("PagerDuty key not configured")
                        continue
                    await self._send_pagerduty(event, summary)
                    results["pagerduty"] = True
                    
            except Exception as e:
                results["errors"].append(f"{dest}: {str(e)}")
        
        return results
    
    def _build_slack_message(
        self,
        event: NormalisedEvent,
        summary: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Build Slack message payload."""
        severity_color = self._get_severity_color(event.severity)
        
        # Build title
        title = f"🚨 Incident: {event.service}"
        if summary:
            title = f"🚨 {summary.get('title', f'Incident: {event.service}')}"
        
        # Build fields
        fields = [
            {
                "title": "Service",
                "value": event.service,
                "short": True
            },
            {
                "title": "Environment",
                "value": event.env,
                "short": True
            },
            {
                "title": "Severity",
                "value": f"{event.severity}/100",
                "short": True
            },
            {
                "title": "Type",
                "value": event.type,
                "short": True
            }
        ]
        
        if summary:
            fields.extend([
                {
                    "title": "Category",
                    "value": summary.get('category', 'Unknown'),
                    "short": True
                },
                {
                    "title": "Root Cause",
                    "value": summary.get('root_cause', 'Unknown'),
                    "short": False
                }
            ])
        
        # Build payload
        payload = {
            "attachments": [
                {
                    "color": severity_color,
                    "title": title,
                    "fields": fields,
                    "footer": "Incident Intel",
                    "ts": event.ts // 1000
                }
            ]
        }
        
        if summary:
            summary_text = summary.get('summary', '')
            if summary_text:
                payload["attachments"][0]["text"] = summary_text
            
            # Add recommended actions
            actions = summary.get('recommended_actions', [])
            if actions:
                payload["attachments"].append({
                    "color": severity_color,
                    "title": "Recommended Actions",
                    "text": "\n".join([f"• {action}" for action in actions])
                })
        
        return payload
    
    def _get_severity_color(self, severity: int) -> str:
        """Get Slack color for severity level."""
        if severity >= 80:
            return "danger"  # Red
        elif severity >= 50:
            return "warning"  # Yellow
        else:
            return "good"  # Green
    
    async def _send_slack(
        self,
        event: NormalisedEvent,
        summary: Optional[Dict[str, Any]]
    ) -> None:
        """Send notification to Slack webhook."""
        payload = self._build_slack_message(event, summary)
        
        response = await self.http_client.post(
            self.slack_webhook_url,
            json=payload
        )
        response.raise_for_status()
    
    def _build_pagerduty_payload(
        self,
        event: NormalisedEvent,
        summary: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Build PagerDuty event payload."""
        # Determine severity for PagerDuty
        if event.severity >= 80:
            pd_severity = "critical"
        elif event.severity >= 60:
            pd_severity = "error"
        elif event.severity >= 40:
            pd_severity = "warning"
        else:
            pd_severity = "info"
        
        # Build summary
        if summary:
            pd_summary = summary.get('title', f'Incident: {event.service}')
        else:
            pd_summary = f"{event.type.upper()} Alert: {event.service}"
        
        payload = {
            "routing_key": self.pagerduty_key,
            "event_action": "trigger",
            "dedup_key": str(event.id),
            "payload": {
                "summary": pd_summary,
                "severity": pd_severity,
                "source": event.service,
                "component": event.service,
                "group": event.env,
                "class": event.type,
                "custom_details": {
                    "event_id": str(event.id),
                    "severity_score": event.severity,
                    "timestamp": event.ts,
                    "payload": event.payload
                }
            }
        }
        
        if summary:
            payload["payload"]["custom_details"].update({
                "category": summary.get('category'),
                "root_cause": summary.get('root_cause'),
                "affected_services": summary.get('affected_services', []),
                "recommended_actions": summary.get('recommended_actions', [])
            })
        
        return payload
    
    async def _send_pagerduty(
        self,
        event: NormalisedEvent,
        summary: Optional[Dict[str, Any]]
    ) -> None:
        """Send event to PagerDuty Events API v2."""
        payload = self._build_pagerduty_payload(event, summary)
        
        response = await self.http_client.post(
            "https://events.pagerduty.com/v2/enqueue",
            json=payload
        )
        response.raise_for_status()
    
    async def close(self) -> None:
        """Close HTTP client."""
        await self.http_client.aclose()
