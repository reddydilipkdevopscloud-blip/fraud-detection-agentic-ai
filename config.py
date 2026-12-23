"""Configuration for the fraud intelligence LangGraph agent.

Central registry for the existing Databricks resources used by the
fraud agent. Every endpoint, index, and schema referenced here already
exists and must not be re-created or modified.
"""

import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

# ---------------------------------------------------------------------
# LLM (existing Model Serving endpoint)
# ---------------------------------------------------------------------
LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
LLM_TEMPERATURE = 0.1
LLM_MAX_TOKENS = 1500

# ---------------------------------------------------------------------
# Fraud prediction model serving endpoint (existing)
# ---------------------------------------------------------------------
FRAUD_MODEL_ENDPOINT = "fraud-detection-serving"

# ---------------------------------------------------------------------
# Vector Search RAG index (existing)
# ---------------------------------------------------------------------
VECTOR_SEARCH_INDEX = "fraud_detection.rag.fraud_detectionrag"
RAG_NUM_RESULTS = 5
RAG_COLUMNS = ["chunk_id", "source", "chunk_text"]

# ---------------------------------------------------------------------
# LangGraph execution settings
# ---------------------------------------------------------------------
RECURSION_LIMIT = 10

# ---------------------------------------------------------------------
# Investigation integration feature flag (Phase 2B)
# ---------------------------------------------------------------------
# False (default): the HITL graph keeps its exact pre-Phase-2B shape
#   (tools -> human_review). Existing behavior is fully preserved.
# True: wires the investigation subgraph into the flow
#   (tools -> prediction_handoff -> investigation -> human_review).
# Read at graph-build time; enable with FRAUD_INVESTIGATION_ENABLED=true.
FRAUD_INVESTIGATION_ENABLED = os.environ.get(
    "FRAUD_INVESTIGATION_ENABLED", ""
).strip().lower() in ("1", "true", "yes", "on")

# ---------------------------------------------------------------------
# Served model input contract: fraud_detection.ml_models.fraud_random_forest
# version 1 requires exactly these 15 input fields.
# ---------------------------------------------------------------------
MODEL_INPUT_FIELDS = [
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "is_transfer",
    "is_cash_out",
    "is_payment",
    "log_amount",
    "amount_to_old_balance_ratio",
    "origin_balance_change",
    "destination_balance_change",
    "origin_balance_mismatch",
]

VALID_TRANSACTION_TYPES = [
    "PAYMENT",
    "TRANSFER",
    "CASH_OUT",
    "DEBIT",
    "CASH_IN",
]

# ---------------------------------------------------------------------
# Model Serving timeout (U7.5.1 cold-start resilience)
# ---------------------------------------------------------------------
# The fraud-detection-serving endpoint scales to zero after ~30 min
# idle and its cold start measures 79-105s — longer than the SDK's
# default 60s HTTP timeout (observed ReadTimeout at 60.05s in U7.5).
# 180s lets a cold-start query complete instead of timing out.
HTTP_TIMEOUT_SECONDS = 180

# ---------------------------------------------------------------------
# Shared WorkspaceClient (single instance, lazily created)
# ---------------------------------------------------------------------
_workspace_client = None


def get_workspace_client() -> WorkspaceClient:
    """Return the shared WorkspaceClient, creating it once.

    Used by the fraud_prediction tool (Model Serving), the RAG
    retriever (Vector Search) and the health probes — one configured
    client, no ad-hoc client construction elsewhere.
    """
    global _workspace_client
    if _workspace_client is None:
        _workspace_client = WorkspaceClient(
            config=Config(http_timeout_seconds=HTTP_TIMEOUT_SECONDS)
        )
    return _workspace_client
