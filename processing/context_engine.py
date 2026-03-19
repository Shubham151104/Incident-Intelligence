import json
import time
from typing import Dict, List, Any, Optional
import chromadb
from chromadb.api.async_api import AsyncClientAPI
from openai import AsyncOpenAI
from config.settings import settings
from ingestion.schema import NormalisedEvent


class ContextEngine:
    """Builds and retrieves incident context using ChromaDB vector storage."""
    
    def __init__(self, openai_client: AsyncOpenAI, chroma_client: AsyncClientAPI):
        self.openai = openai_client
        self.chroma = chroma_client
        self.collection_name = "incidents"
        self.collection = None
    
    async def setup(self) -> None:
        """Create collection if it doesn't exist."""
        try:
            self.collection = await self.chroma.get_collection(self.collection_name)
        except Exception:
            self.collection = await self.chroma.create_collection(
                name=self.collection_name,
                metadata={"description": "Incident context storage"}
            )
    
    async def _generate_embedding(self, text: str) -> List[float]:
        """Generate embedding using OpenAI."""
        response = await self.openai.embeddings.create(
            model="text-embedding-3-small",
            input=text
        )
        return response.data[0].embedding
    
    def _build_incident_text(self, event: NormalisedEvent, context: Dict[str, Any]) -> str:
        """Build searchable text from incident event and context."""
        parts = [
            f"Service: {event.service}",
            f"Environment: {event.env}",
            f"Type: {event.type}",
            f"Severity: {event.severity}",
        ]
        
        # Add tags
        if event.tags:
            parts.append(f"Tags: {', '.join(event.tags)}")
        
        # Add payload content
        payload_text = json.dumps(event.payload, default=str)
        parts.append(f"Payload: {payload_text}")
        
        # Add aggregation context if available
        if "aggregated" in context:
            agg = context["aggregated"]
            parts.append(
                f"Metrics - count: {agg.get('count', 0)}, "
                f"avg: {agg.get('avg', 0):.2f}, "
                f"ewma: {agg.get('ewma', 0):.2f}"
            )
        
        # Add anomaly info if available
        if "anomaly" in context:
            anomaly = context["anomaly"]
            parts.append(
                f"Anomaly detected - type: {anomaly.get('type', 'unknown')}, "
                f"z_score: {anomaly.get('z_score', 0):.2f}"
            )
        
        return "\n".join(parts)
    
    async def store(
        self,
        event: NormalisedEvent,
        context: Dict[str, Any],
        incident_id: str
    ) -> None:
        """Store incident context in ChromaDB."""
        if not self.collection:
            await self.setup()
        
        text = self._build_incident_text(event, context)
        embedding = await self._generate_embedding(text)
        
        # Build metadata
        metadata = {
            "service": event.service,
            "env": event.env,
            "type": event.type,
            "severity": event.severity,
            "timestamp": event.ts,
            "incident_id": incident_id
        }
        
        # Add tags to metadata
        for i, tag in enumerate(event.tags):
            metadata[f"tag_{i}"] = tag
        
        await self.collection.add(
            ids=[incident_id],
            embeddings=[embedding],
            metadatas=[metadata],
            documents=[text]
        )
    
    async def retrieve_similar(
        self,
        event: NormalisedEvent,
        n_results: int = 5,
        min_similarity: float = 0.7
    ) -> List[Dict[str, Any]]:
        """Retrieve similar incidents from ChromaDB."""
        if not self.collection:
            await self.setup()
        
        # Build query text from event
        text = self._build_incident_text(event, {})
        embedding = await self._generate_embedding(text)
        
        results = await self.collection.query(
            query_embeddings=[embedding],
            n_results=n_results,
            include=["metadatas", "documents", "distances"]
        )
        
        # Process results
        similar_incidents = []
        if results and results["ids"]:
            for i, incident_id in enumerate(results["ids"][0]):
                distance = results["distances"][0][i] if results["distances"] else 1.0
                similarity = 1.0 - distance
                
                if similarity >= min_similarity:
                    similar_incidents.append({
                        "incident_id": incident_id,
                        "similarity": similarity,
                        "metadata": results["metadatas"][0][i] if results["metadatas"] else {},
                        "document": results["documents"][0][i] if results["documents"] else ""
                    })
        
        # Sort by similarity descending
        similar_incidents.sort(key=lambda x: x["similarity"], reverse=True)
        return similar_incidents
    
    async def get_recent_by_service(
        self,
        service: str,
        n_results: int = 10
    ) -> List[Dict[str, Any]]:
        """Get recent incidents for a specific service."""
        if not self.collection:
            await self.setup()
        
        results = await self.collection.get(
            where={"service": service},
            limit=n_results,
            include=["metadatas", "documents"]
        )
        
        incidents = []
        if results and results["ids"]:
            for i, incident_id in enumerate(results["ids"]):
                incidents.append({
                    "incident_id": incident_id,
                    "metadata": results["metadatas"][i] if results["metadatas"] else {},
                    "document": results["documents"][i] if results["documents"] else ""
                })
        
        # Sort by timestamp descending
        incidents.sort(
            key=lambda x: x.get("metadata", {}).get("timestamp", 0),
            reverse=True
        )
        return incidents
