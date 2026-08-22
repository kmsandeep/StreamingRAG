"""
Application settings loaded from environment variables.

pydantic-settings reads values from the environment (and optionally a .env file)
and validates them at startup — failing loudly if a required variable is missing
rather than crashing at first use. All os.getenv() calls are eliminated.
"""
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Hugging Face model identifier — override to switch embedding models
    embedding_model_name: str = "BAAI/bge-small-en-v1.5"
    log_level: str = "INFO"
    port: int = 8001

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",   # tolerate extra env vars (e.g. Docker Compose injects many)
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Singleton — parsed once at first call, cached for the process lifetime."""
    return Settings()
