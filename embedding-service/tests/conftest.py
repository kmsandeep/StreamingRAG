"""
Shared pytest fixtures.

The key fixture is `client`: it creates an app via create_app(), injects a
mock ModelService into app.state BEFORE the lifespan runs, then wraps it in
FastAPI's TestClient. This avoids loading the real bge-small model during tests.

How the mock injection works:
  We monkeypatch the `ModelService` class inside the app module so the lifespan
  context manager receives the mock when it calls ModelService(model_name).
"""
import numpy as np
import pytest
from fastapi.testclient import TestClient
from unittest.mock import MagicMock

from embedding_service.services.model_service import ModelService


@pytest.fixture
def mock_model_service() -> MagicMock:
    svc = MagicMock(spec=ModelService)
    svc.model_name = "test-model"
    svc.dimension = 384
    # Return unit-norm random vectors for any batch of texts
    svc.encode_batch.side_effect = lambda texts: (
        lambda raw: raw / np.linalg.norm(raw, axis=1, keepdims=True)
    )(np.random.rand(len(texts), 384).astype("float32"))
    return svc


@pytest.fixture
def client(mock_model_service: MagicMock, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    # Patch ModelService so lifespan gets the mock, not a real model load
    monkeypatch.setattr(
        "embedding_service.app.ModelService",
        lambda model_name: mock_model_service,
    )
    from embedding_service.app import create_app
    app = create_app()
    with TestClient(app, raise_server_exceptions=True) as c:
        yield c
