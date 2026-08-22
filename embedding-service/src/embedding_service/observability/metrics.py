"""
Prometheus metrics setup using prometheus-fastapi-instrumentator.

Exposes /metrics endpoint scraped by Prometheus every 15 s (configured in
prometheus/prometheus.yml). Tracks per-endpoint: request count, latency
histogram, and in-flight requests.

Why not OpenTelemetry?
  For a single-service portfolio demo, prometheus-fastapi-instrumentator is
  simpler — no collector sidecar, no OTLP config. Switch to OTel when adding
  distributed tracing across multiple services.
"""
from fastapi import FastAPI
from prometheus_fastapi_instrumentator import Instrumentator


def setup_metrics(app: FastAPI) -> None:
    Instrumentator(
        should_group_status_codes=True,
        should_ignore_untemplated=True,
    ).instrument(app).expose(app, include_in_schema=False)
