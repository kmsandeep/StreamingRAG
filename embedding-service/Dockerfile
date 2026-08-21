FROM python:3.11-slim

WORKDIR /app

# Install dependencies before copying source (layer cache: only re-runs when requirements.txt changes)
# --index-url: use PyTorch CPU-only wheel index to avoid pulling the ~4GB CUDA build.
COPY requirements.txt .
RUN pip install --no-cache-dir \
    --extra-index-url https://download.pytorch.org/whl/cpu \
    -r requirements.txt

COPY main.py .

# Pre-download the bge-small model into the image layer so container startup is instant.
# Without this, the first container run triggers a ~134MB download from Hugging Face,
# which fails in air-gapped environments and adds 30-60s to startup time.
#
# The model is stored at /root/.cache/huggingface/hub inside the image.
# If a named Docker volume is mounted there (see docker-compose.yml), the volume
# takes precedence — allowing model updates without rebuilding the image.
RUN python -c "\
from sentence_transformers import SentenceTransformer; \
model = SentenceTransformer('BAAI/bge-small-en-v1.5'); \
print('Model pre-download complete. Dim:', model.get_sentence_embedding_dimension())"

EXPOSE 8001

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
