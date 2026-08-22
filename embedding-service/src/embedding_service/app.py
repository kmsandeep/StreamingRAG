"""
Application factory.

create_app() is called by the Dockerfile CMD (via uvicorn embedding_service.app:app)
and by tests (which can inject a mock model_service into app.state before calling
TestClient, bypassing the real model load).

Why app factory pattern instead of a module-level `app = FastAPI()`?
  - Tests can create isolated app instances with different state (e.g. mock model)
  - Avoids side effects at import time (model loading, Prometheus registration)
  - The lifespan context manager cleanly separates startup/shutdown from routing
"""
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api.routes import router
from .core.config import get_settings
from .core.logging import configure_logging
from .observability.metrics import setup_metrics
from .services.model_service import ModelService


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Load model at startup; release on shutdown."""
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.model_service = ModelService(settings.embedding_model_name)
    yield
    app.state.model_service = None


def create_app() -> FastAPI:
    app = FastAPI(
        title="Streaming RAG — Embedding Service",
        version="0.4.0",
        description=(
            "Converts text chunks to L2-normalised 384-dim vectors "
            "using BAAI/bge-small-en-v1.5 (CPU, no API key required)."
        ),
        lifespan=lifespan,
    )
    setup_metrics(app)
    app.include_router(router)
    return app


# Module-level instance for uvicorn: `uvicorn embedding_service.app:app`
app = create_app()
