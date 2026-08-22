"""
API-level tests for /health and /embed endpoints.
Uses the mock_model_service fixture — no real model is loaded.
"""


def test_health_returns_ok(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["model"] == "test-model"
    assert body["model_loaded"] is True
    assert body["dimension"] == 384


def test_embed_single_chunk(client):
    resp = client.post("/embed", json={
        "chunks": [{"chunkId": "doc-1_0", "text": "Kafka is a distributed event log."}]
    })
    assert resp.status_code == 200
    body = resp.json()
    assert len(body["embeddings"]) == 1
    assert body["embeddings"][0]["chunkId"] == "doc-1_0"
    assert len(body["embeddings"][0]["vector"]) == 384
    assert body["dimension"] == 384
    assert body["model"] == "test-model"


def test_embed_multiple_chunks_preserves_order(client):
    resp = client.post("/embed", json={
        "chunks": [
            {"chunkId": "z-chunk", "text": "First text"},
            {"chunkId": "a-chunk", "text": "Second text"},
            {"chunkId": "m-chunk", "text": "Third text"},
        ]
    })
    assert resp.status_code == 200
    ids = [e["chunkId"] for e in resp.json()["embeddings"]]
    assert ids == ["z-chunk", "a-chunk", "m-chunk"]


def test_embed_empty_chunks_returns_422(client):
    resp = client.post("/embed", json={"chunks": []})
    assert resp.status_code == 422


def test_embed_missing_chunks_field_returns_422(client):
    resp = client.post("/embed", json={})
    assert resp.status_code == 422


def test_metrics_endpoint_is_exposed(client):
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert b"http_requests_total" in resp.content or b"HELP" in resp.content
