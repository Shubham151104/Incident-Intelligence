import json
from typing import Dict, List, Any

import chromadb
from chromadb.api import ClientAPI
from openai import AsyncOpenAI


class RAGStore:
    """ChromaDB-based store for incident retrieval with OpenAI embeddings."""
    
    def __init__(self, chroma_path: str = "./chroma_db"):
        self.chroma_path = chroma_path
        self.client: ClientAPI = chromadb.PersistentClient(path=chroma_path)
        self.embedding_client = AsyncOpenAI()
        self.collection = None
    
    def _get_collection(self):
        """Get or create the incidents collection."""
        if self.collection is None:
            self.collection = self.client.get_or_create_collection(
                name="incidents",
                metadata={"hnsw:space": "cosine"}
            )
        return self.collection
    
    async def _embed_text(self, text: str) -> List[float]:
        """Generate embedding for text using OpenAI."""
        response = await self.embedding_client.embeddings.create(
            model="text-embedding-3-small",
            input=[text]
        )
        return response.data[0].embedding
    
    async def store_incident(
        self,
        incident_id: str,
        context: Dict[str, Any],
        analysis: Dict[str, Any]
    ) -> None:
        """Store an incident with its context and analysis."""
        # Serialize both dicts to JSON
        document = json.dumps({
            "context": context,
            "analysis": analysis
        })
        
        # Generate embedding
        embedding = await self._embed_text(document)
        
        # Extract metadata
        service = context.get("anomaly", {}).get("service", "unknown")
        severity = analysis.get("severity", "unknown")
        
        # Get collection and store
        collection = self._get_collection()
        
        collection.add(
            ids=[incident_id],
            embeddings=[embedding],
            documents=[document],
            metadatas=[{
                "service": service,
                "severity": severity,
                "incident_id": incident_id
            }]
        )
    
    async def find_similar(
        self,
        context: Dict[str, Any],
        n: int = 3
    ) -> List[Dict[str, Any]]:
        """Find similar incidents based on context."""
        # Serialize context for embedding
        context_text = json.dumps(context)
        
        # Generate embedding
        embedding = await self._embed_text(context_text)
        
        # Get collection
        collection = self._get_collection()
        
        # Check if collection has any documents
        try:
            count = collection.count()
            if count == 0:
                return []
        except Exception:
            # If count fails, try query anyway
            pass
        
        # Query for similar documents
        try:
            results = collection.query(
                query_embeddings=[embedding],
                n_results=n,
                include=["documents", "metadatas", "distances"]
            )
            
            # Parse and return results
            similar_incidents = []
            
            if results and results.get("documents"):
                documents = results["documents"][0]
                metadatas = results.get("metadatas", [[]])[0]
                distances = results.get("distances", [[]])[0]
                
                for i, doc in enumerate(documents):
                    try:
                        parsed = json.loads(doc)
                        parsed["_metadata"] = metadatas[i] if i < len(metadatas) else {}
                        parsed["_similarity_score"] = 1 - (distances[i] if i < len(distances) else 0)
                        similar_incidents.append(parsed)
                    except json.JSONDecodeError:
                        continue
            
            return similar_incidents
            
        except Exception:
            # Return empty list on any error (including empty collection)
            return []
