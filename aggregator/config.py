from pydantic_settings import BaseSettings
from functools import lru_cache

class Settings(BaseSettings):
    APP_NAME: str = "Distributed Log Aggregator"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False
    
    # Database
    DATABASE_URL: str = "postgresql://aggregator_user:aggregator_pass@localhost:5432/aggregator_db"
    
    # Redis
    REDIS_URL: str = "redis://localhost:6379"
    
    # Worker Configuration
    WORKERS: int = 4
    LOG_LEVEL: str = "INFO"

    class Config:
        env_file = ".env"

@lru_cache()
def get_settings():
    return Settings()
