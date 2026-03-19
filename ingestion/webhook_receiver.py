import hashlib
import hmac
from typing import Dict, Any

from fastapi import APIRouter, Request, HTTPException, Body
from config.settings import settings


router = APIRouter()


@router.post("/webhook/{source}")
async def receive_webhook(source: str, request: Request):
    """Receive webhook from alerting sources with HMAC verification."""
    # Read raw request body
    body = await request.body()
    
    # Get signature from header
    signature = request.headers.get("X-Signature")
    if not signature:
        raise HTTPException(status_code=401, detail="Missing signature")
    
    # Verify HMAC-SHA256 signature
    secret = settings.OPENAI_API_KEY  # Using OPENAI_API_KEY as webhook secret for now
    expected_signature = hmac.new(
        secret.encode('utf-8'),
        body,
        hashlib.sha256
    ).hexdigest()
    
    if not hmac.compare_digest(signature, expected_signature):
        raise HTTPException(status_code=401, detail="Invalid signature")
    
    # Parse body as JSON
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    
    # TODO: Process the event
    
    return {"status": "received", "source": source}
