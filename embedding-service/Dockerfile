# =============================================================
# Embedding Service Dockerfile
#
# Build context: ./embedding-service/
# Stage 1: install deps + pre-download model (heavy, cached)
# Final:   slim runtime image
# =============================================================
FROM python:3.11-slim

WORKDIR /app

# Copy project definition first — layer cache: deps only reinstall when
# pyproject.toml changes, not on every source change.
COPY pyproject.toml .

# Copy source package before pip install (setuptools needs it for editable installs)
COPY src/ ./src/

# Upgrade pip and setuptools before installing — the base image ships with an
# old setuptools that lacks the setuptools.backends module required by pyproject.toml.
RUN pip install --no-cache-dir --upgrade pip "setuptools>=68"

# Install runtime deps.
# --extra-index-url: CPU-only PyTorch wheel (~600 MB vs ~4 GB CUDA build).
RUN pip install --no-cache-dir \
    --extra-index-url https://download.pytorch.org/whl/cpu \
    .

# Pre-download bge-small into the image layer.
# Without this, first container start triggers a ~134 MB Hugging Face download.
# A named Docker volume (bge-model-cache) is mounted at runtime to persist the
# model across container restarts without re-downloading.
RUN python -c "\
from sentence_transformers import SentenceTransformer; \
m = SentenceTransformer('BAAI/bge-small-en-v1.5'); \
print('Model pre-download complete. Dim:', m.get_sentence_embedding_dimension())"

EXPOSE 8001

# Entry point: uvicorn targets the module-level `app` instance in app.py
CMD ["uvicorn", "embedding_service.app:app", "--host", "0.0.0.0", "--port", "8001"]
