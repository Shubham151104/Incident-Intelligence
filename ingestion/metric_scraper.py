import asyncio
import logging
import re
import time
from typing import Dict, List, Any

import httpx


logger = logging.getLogger(__name__)


async def scrape_metrics(endpoint: str) -> List[Dict[str, Any]]:
    """Scrape metrics from a Prometheus-format endpoint."""
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(endpoint)
            response.raise_for_status()
            
            metrics = []
            scraped_at = int(time.time() * 1000)
            
            for line in response.text.splitlines():
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                
                # Parse metric line: metric_name{label1="value1",label2="value2"} value
                match = re.match(r'^([^{}]+)\{?([^{}]*)\}?\s+([^\s]+)$', line)
                if not match:
                    continue
                
                name = match.group(1).strip()
                labels_str = match.group(2).strip()
                value_str = match.group(3).strip()
                
                # Parse labels
                labels = {}
                if labels_str:
                    for label_pair in labels_str.split(','):
                        if '=' in label_pair:
                            key, value = label_pair.split('=', 1)
                            labels[key.strip()] = value.strip('"\'')
                
                # Parse value
                try:
                    value = float(value_str)
                except ValueError:
                    continue
                
                metrics.append({
                    'name': name,
                    'labels': labels,
                    'value': value,
                    'scraped_at': scraped_at
                })
            
            return metrics
            
    except httpx.RequestError as e:
        logger.error(f"Failed to scrape metrics from {endpoint}: {e}")
        return []
    except Exception as e:
        logger.error(f"Error parsing metrics from {endpoint}: {e}")
        return []
