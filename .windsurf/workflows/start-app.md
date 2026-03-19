---
description: How to start the incident-intel application
tags: [deployment, runtime]
---

# Start Incident Intel Application

## Prerequisites
- Python 3.12+ installed
- PostgreSQL running locally or accessible
- Redis running locally or accessible
- ChromaDB running (local or server mode)
- OpenAI API key configured in `.env` file

## Steps

1. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

2. **Configure environment**
   - Copy `.env.example` to `.env`
   - Fill in your OpenAI API key and database URLs

3. **Start the application**
   ```bash
   python main.py
   ```
   Or using uvicorn directly:
   ```bash
   uvicorn main:app --host 0.0.0.0 --port 8000
   ```

4. **Verify health**
   - Visit `http://localhost:8000/health` to check status

## Dependencies Required
- PostgreSQL: Stores all events persistently
- Redis: Event streaming and baseline storage
- ChromaDB: Vector storage for incident similarity
- OpenAI API: LLM for incident summarisation

## Configuration (.env)
- `OPENAI_API_KEY`: Required for LLM features
- `POSTGRES_DSN`: PostgreSQL connection string
- `REDIS_URL`: Redis connection string
- `CHROMA_PATH`: Local path or server URL for ChromaDB
