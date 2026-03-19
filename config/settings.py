from pydantic import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    OPENAI_API_KEY: str
    REDIS_URL: str = "redis://localhost:6379"
    POSTGRES_DSN: str
    CHROMA_PATH: str = "./chroma_db"
    ANOMALY_Z_THRESHOLD: float = 3.0
    EWMA_ALPHA: float = 0.2
    ALERT_WINDOW_MINUTES: int = 10
    SLACK_WEBHOOK_URL: Optional[str] = None
    PAGERDUTY_API_KEY: Optional[str] = None

    class Config:
        env_file = ".env"


settings = Settings()
