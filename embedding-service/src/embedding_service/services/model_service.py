"""
ModelService — owns the loaded SentenceTransformer model.

Stored in app.state (not a module-level global) so tests can inject a mock
without patching module internals. This is the standard FastAPI pattern for
heavyweight singletons that must survive the request lifecycle.

Why encode on CPU only?
  The Docker image uses the cpu-only PyTorch wheel (~600 MB vs ~4 GB for CUDA).
  For a portfolio demo running on a laptop, CPU inference is fine. The model
  processes a 500-token chunk in ~50 ms on a modern CPU, which is fast enough
  for the single-document ingestion throughput of this system.
"""
import logging

import numpy as np
from sentence_transformers import SentenceTransformer

log = logging.getLogger(__name__)


class ModelService:
    """Loads and holds the embedding model. Thread-safe for read-only encode calls."""

    def __init__(self, model_name: str) -> None:
        log.info("Loading embedding model: %s", model_name)
        self._model = SentenceTransformer(model_name)
        self._model_name = model_name

        # Warm-up probe: verify the model works and record the output dimension
        probe: np.ndarray = self._model.encode(["probe"], normalize_embeddings=True)
        self._dimension: int = probe.shape[1]
        log.info("Model loaded. name=%s  dimension=%d", model_name, self._dimension)

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def dimension(self) -> int:
        return self._dimension

    # ------------------------------------------------------------------
    # Encoding
    # ------------------------------------------------------------------

    def encode_batch(self, texts: list[str]) -> np.ndarray:
        """
        Encode a list of texts into L2-normalised vectors.

        normalize_embeddings=True: after normalization, cosine(a,b) == dot(a,b).
        Qdrant uses SIMD dot-product on normalised vectors, giving ~4x faster
        ANN search than computing full cosine similarity.

        show_progress_bar=False: progress bars pollute structured JSON logs.
        """
        return self._model.encode(
            texts,
            normalize_embeddings=True,
            show_progress_bar=False,
            convert_to_numpy=True,
        )
