"""Observability package (U7.2): Prometheus instrumentation for the
agent/LangGraph workflow and the Celery worker, plus the worker metrics
HTTP server that finally scrapes the Kafka client registry.

Import order safety: this package imports nothing from api/, worker/ or
investigation/ — those modules import it — so there are no cycles.
"""

from .agent_metrics import AGENT_REGISTRY, observe_node, observe_llm_response
from .celery_metrics import CELERY_REGISTRY, setup_celery_metrics
from .worker_metrics import render_worker_metrics, start_worker_metrics_server

__all__ = [
    "AGENT_REGISTRY",
    "CELERY_REGISTRY",
    "observe_node",
    "observe_llm_response",
    "render_worker_metrics",
    "setup_celery_metrics",
    "start_worker_metrics_server",
]
