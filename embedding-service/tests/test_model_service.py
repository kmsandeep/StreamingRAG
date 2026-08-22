"""
Unit tests for ModelService — verifies encode_batch output shape and normalization.
Patches SentenceTransformer so no real model is loaded.
"""
import numpy as np
import pytest
from unittest.mock import patch, MagicMock


def _make_mock_st(batch_size: int, dim: int):
    """Returns a SentenceTransformer mock that returns unit-norm vectors."""
    instance = MagicMock()
    # First encode call is the startup probe (1 text); subsequent calls are real batches
    probe = np.ones((1, dim), dtype="float32")
    probe /= np.linalg.norm(probe, axis=1, keepdims=True)
    batch = np.random.rand(batch_size, dim).astype("float32")
    batch /= np.linalg.norm(batch, axis=1, keepdims=True)
    instance.encode.side_effect = [probe, batch]
    return instance


def test_encode_batch_output_shape():
    dim, n = 384, 3
    with patch("embedding_service.services.model_service.SentenceTransformer") as MockST:
        MockST.return_value = _make_mock_st(n, dim)
        from embedding_service.services.model_service import ModelService
        svc = ModelService("test-model")

    result = svc.encode_batch(["a", "b", "c"])
    assert result.shape == (n, dim)


def test_encode_batch_vectors_are_unit_norm():
    """After L2 normalisation each vector should have norm ≈ 1.0."""
    dim, n = 384, 4
    with patch("embedding_service.services.model_service.SentenceTransformer") as MockST:
        MockST.return_value = _make_mock_st(n, dim)
        from embedding_service.services.model_service import ModelService
        svc = ModelService("test-model")

    vectors = svc.encode_batch(["a", "b", "c", "d"])
    norms = np.linalg.norm(vectors, axis=1)
    np.testing.assert_allclose(norms, 1.0, atol=1e-5)


def test_dimension_property_matches_probe():
    dim = 384
    with patch("embedding_service.services.model_service.SentenceTransformer") as MockST:
        instance = MagicMock()
        probe = np.ones((1, dim), dtype="float32")
        probe /= np.linalg.norm(probe)
        instance.encode.return_value = probe
        MockST.return_value = instance
        from embedding_service.services.model_service import ModelService
        svc = ModelService("test-model")

    assert svc.dimension == dim
    assert svc.model_name == "test-model"
