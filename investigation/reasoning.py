"""LLM reasoning and deterministic safety guardrails.

The existing Llama 3.3 70B endpoint (llm.get_llm()) is prompted for
strict JSON which is validated against CorrelationResult. The
Databricks foundation-model endpoint does not enforce a JSON schema, so
parsing is defensive: extract -> validate -> one repair retry ->
deterministic degraded fallback (the graph never crashes on a bad LLM
response).

SAFETY MODEL:
  - The LLM only PROPOSES (alignment, cited evidence, missing info,
    action, confidence).
  - The final recommended_action is ALWAYS derived by the deterministic
    guardrail in derive_recommendation(). The agent never approves or
    rejects a transaction and never claims fraud is confirmed.
  - LLM-cited evidence is filtered against the chunk_ids actually
    returned by the existing RAG retriever, so fabricated citations
    cannot survive into the report.
  - Confidence is capped by evidence health (degraded / no evidence /
    weak alignment).
"""

from __future__ import annotations

import json
from typing import Any, Callable, Dict, List, Optional, Tuple, Type, TypeVar

from pydantic import BaseModel, ValidationError

from .schemas import (
    CorrelationResult,
    EvidenceReference,
    InvestigationReport,
    ModelPrediction,
    RiskIndicator,
)

T = TypeVar("T", bound=BaseModel)

# Confidence caps applied by the guardrail (evidence-health based)
CONFIDENCE_CAP_DEGRADED = 0.3
CONFIDENCE_CAP_NO_EVIDENCE = 0.5
CONFIDENCE_CAP_WEAK_ALIGNMENT = 0.6
CONFIDENCE_DEFAULT = 0.5

_NO_EVIDENCE_NOTE = (
    "No corroborating investigation knowledge was available to support "
    "or refute the model prediction."
)


# ---------------------------------------------------------------------
# Defensive JSON extraction + validated LLM invocation
# ---------------------------------------------------------------------

def extract_json_object(text: str) -> Optional[dict]:
    """Extract the first balanced JSON object from an LLM response.

    Handles common failure modes: prose around the object, multiple
    objects, unescaped prose braces inside strings.
    """
    if not text:
        return None
    start = text.find("{")
    while start != -1:
        depth = 0
        in_string = False
        escape = False
        for i in range(start, len(text)):
            ch = text[i]
            if in_string:
                if escape:
                    escape = False
                elif ch == "\\":
                    escape = True
                elif ch == '"':
                    in_string = False
            else:
                if ch == '"':
                    in_string = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            return json.loads(text[start : i + 1])
                        except json.JSONDecodeError:
                            break
        start = text.find("{", start + 1)
    return None


def invoke_structured(
    llm: Any,
    prompt: str,
    schema: Type[T],
    max_retries: int = 1,
) -> Tuple[Optional[T], Optional[str]]:
    """Invoke the LLM and validate its strict-JSON output against
    `schema`.

    Returns (parsed_model, error). NEVER raises: transport errors,
    timeouts, malformed output and schema violations all degrade to
    (None, reason) so the graph can continue with the deterministic
    fallback path.
    """
    message = prompt
    last_error = "unknown"
    for _attempt in range(max_retries + 1):
        try:
            response = llm.invoke(message)
        except Exception as exc:  # incl. timeouts — no point retrying
            last_error = f"llm_invoke_failed: {type(exc).__name__}"
            break
        content = getattr(response, "content", response)
        if not isinstance(content, str):
            content = str(content)
        data = extract_json_object(content)
        if data is None:
            last_error = "no_json_object_in_response"
            message = (
                prompt
                + "\n\nYour previous reply was not a valid JSON object. "
                "Reply again with ONLY the JSON object, no other text."
            )
            continue
        try:
            return schema.model_validate(data), None
        except ValidationError as exc:
            last_error = (
                f"schema_validation_failed: {exc.error_count()} field error(s)"
            )
            message = (
                prompt
                + f"\n\nYour previous JSON failed validation ({last_error}). "
                "Reply again with ONLY the corrected JSON object."
            )
    return None, last_error


# ---------------------------------------------------------------------
# Prompt construction
# ---------------------------------------------------------------------

def build_correlation_prompt(
    *,
    transaction: dict,
    prediction: dict,
    context: dict,
    indicators: List[dict],
    documents: List[dict],
) -> str:
    """Build the evidence-correlation prompt for Llama 3.3 70B.

    Note: the prompt necessarily contains transaction details (that is
    the LLM's input, not a log line). The existing observability
    framework never logs prompts or responses — only stage names,
    latencies, statuses and exception type names.
    """
    evidence_blocks = []
    for doc in documents[:10]:
        if not isinstance(doc, dict):
            continue
        evidence_blocks.append(
            f"[{doc.get('chunk_id', '?')}] source={doc.get('source', '?')}\n"
            f"{(doc.get('chunk_text') or '')[:1000]}"
        )
    evidence_text = (
        "\n\n".join(evidence_blocks) if evidence_blocks
        else "(NO EVIDENCE WAS RETRIEVED)"
    )

    indicator_lines = [
        f"- {i.get('indicator')} (severity={i.get('severity')}): {i.get('basis')}"
        for i in indicators
    ] or ["(none detected)"]

    label = prediction.get("label") if isinstance(prediction, dict) else None
    if label == 1:
        label_text = "1 (FRAUD predicted by the existing model)"
    elif label == 0:
        label_text = "0 (LEGITIMATE predicted by the existing model)"
    else:
        label_text = "unavailable"

    return f"""You are an autonomous fraud investigation analyst. Correlate the
existing model prediction, the detected risk indicators, and the retrieved
investigation knowledge.

STRICT RULES
1. Cite ONLY chunk_ids that appear in RETRIEVED EVIDENCE below. If there is
   no evidence, supporting_evidence MUST be [] and evidence_alignment MUST
   be "insufficient".
2. Never claim fraud is confirmed. Never approve or reject the transaction.
   You only PROPOSE an action; a deterministic guardrail makes the final
   decision.
3. Do not invent transaction attributes, sources, or confidence. Confidence
   must reflect evidence strength (not the model score).
4. If information needed for a sound judgment is absent, list it in
   missing_information (e.g. transaction history / velocity, customer risk
   profile, prior alerts, device or geolocation data, counterparty details).

TRANSACTION (raw fields): {transaction}
MODEL PREDICTION: {label_text}
DERIVED CONTEXT: {context}
RISK INDICATORS:
{chr(10).join(indicator_lines)}
RETRIEVED EVIDENCE:
{evidence_text}

Respond with ONLY one JSON object, no other text, with exactly these fields:
{{
  "evidence_alignment": "consistent" | "contradictory" | "insufficient",
  "supporting_evidence": [{{"chunk_id": string, "source": string, "relevance": string}}],
  "missing_information": [string],
  "reasoning_notes": string,
  "proposed_action": "CLEAR" | "INVESTIGATE" | "ESCALATE",
  "confidence": number between 0.0 and 1.0
}}"""


# ---------------------------------------------------------------------
# Deterministic safety guardrails
# ---------------------------------------------------------------------

def filter_supported_evidence(
    correlation: Optional[dict], documents: List[dict]
) -> Tuple[List[dict], int]:
    """Keep only LLM-cited evidence whose chunk_id was actually
    retrieved. Returns (kept_references, dropped_count)."""
    valid_ids = {
        d.get("chunk_id") for d in documents if isinstance(d, dict)
    }
    kept: List[dict] = []
    dropped = 0
    for ref in (correlation or {}).get("supporting_evidence") or []:
        if isinstance(ref, dict) and ref.get("chunk_id") in valid_ids:
            kept.append(ref)
        else:
            dropped += 1
    return kept, dropped


def derive_recommendation(
    *,
    prediction_label: Optional[int],
    indicators: List[dict],
    retrieval_status: str,
    correlation: Optional[dict],
    degraded: bool,
    validation_error: str = "",
) -> Tuple[str, bool, float]:
    """The single source of truth for recommended_action.

    Deterministic policy — the LLM proposal can only be honored inside
    it. Returns (action, requires_human_review, confidence).

    Policy (evaluated in order):
      1. Invalid input (validation error)      -> INVESTIGATE (ESCALATE if
         HIGH indicators) + human review.
      2. Degraded reasoning (LLM failure)      -> INVESTIGATE (ESCALATE if
         HIGH indicators or model-positive) + human review.
      3. Model-positive prediction             -> ESCALATE if any HIGH
         indicator, else INVESTIGATE; always human review.
      4. Model-negative but suspicious         -> ESCALATE if any HIGH
         indicator, else INVESTIGATE (any MEDIUM+); human review.
      5. Model-negative, no indicators         -> CLEAR only when evidence
         retrieval succeeded AND cited evidence exists AND alignment is
         "consistent". Anything less -> INVESTIGATE + human review.

    CLEAR therefore requires BOTH the model and the retrieved evidence
    to agree, with a healthy pipeline; it is never emitted on degraded,
    empty or failed retrieval.
    """
    indicators = indicators or []
    highs = [i for i in indicators if i.get("severity") == "HIGH"]
    mediums = [i for i in indicators if i.get("severity") == "MEDIUM"]
    correlation = correlation or {}
    has_support = bool(correlation.get("supporting_evidence"))
    alignment = correlation.get("evidence_alignment")

    if validation_error:
        action = "ESCALATE" if highs else "INVESTIGATE"
    elif degraded:
        action = "ESCALATE" if (highs or prediction_label == 1) else "INVESTIGATE"
    elif prediction_label == 1:
        action = "ESCALATE" if highs else "INVESTIGATE"
    elif highs or mediums:
        action = "ESCALATE" if highs else "INVESTIGATE"
    elif (
        retrieval_status != "success"
        or not has_support
        or alignment != "consistent"
    ):
        action = "INVESTIGATE"
    else:
        action = "CLEAR"

    requires_human_review = (
        action != "CLEAR"
        or degraded
        or bool(validation_error)
        or retrieval_status != "success"
    )

    # Confidence cap by evidence health
    if degraded or validation_error:
        cap = CONFIDENCE_CAP_DEGRADED
    elif retrieval_status != "success":
        cap = CONFIDENCE_CAP_NO_EVIDENCE
    elif alignment != "consistent":
        cap = CONFIDENCE_CAP_WEAK_ALIGNMENT
    else:
        cap = 1.0

    raw_confidence = correlation.get("confidence")
    if (
        isinstance(raw_confidence, (int, float))
        and not isinstance(raw_confidence, bool)
    ):
        confidence = min(float(raw_confidence), cap)
    else:
        confidence = min(CONFIDENCE_DEFAULT, cap)

    return action, requires_human_review, round(confidence, 2)


# ---------------------------------------------------------------------
# Report assembly (never raises)
# ---------------------------------------------------------------------

def build_investigation_report(
    *,
    investigation_id: str,
    transaction_reference: str,
    transaction: dict,
    prediction: dict,
    context: dict,
    indicators: List[dict],
    documents: List[dict],
    retrieval_status: str,
    correlation: Optional[dict],
    degraded: bool,
    validation_error: str = "",
    prediction_status: str = "ok",
    degradation_reason: Optional[str] = None,
) -> InvestigationReport:
    """Assemble the final validated InvestigationReport.

    Deterministic summary + guardrail decision + (filtered) LLM
    correlation notes. Never raises: an assembly failure yields a
    degraded ESCALATE report routed to human review.
    """
    try:
        try:
            pred_model = ModelPrediction.model_validate(prediction or {})
        except Exception:
            pred_model = ModelPrediction(
                label=None, raw_response=str(prediction)[:300]
            )
        label = pred_model.label

        try:
            indicator_models = [
                RiskIndicator.model_validate(i) for i in indicators
            ]
        except ValidationError:
            indicator_models = []
            degraded = True

        action, needs_review, confidence = derive_recommendation(
            prediction_label=label,
            indicators=[i.model_dump() for i in indicator_models],
            retrieval_status=retrieval_status,
            correlation=correlation or {},
            degraded=degraded,
            validation_error=validation_error,
        )

        kept_refs, dropped = filter_supported_evidence(
            correlation or {}, documents
        )
        doc_sources = {
            d.get("chunk_id"): d.get("source", "")
            for d in documents
            if isinstance(d, dict)
        }
        kept_models = [EvidenceReference.model_validate(r) for r in kept_refs]
        evidence_sources = sorted(
            {doc_sources.get(r.chunk_id, r.source) for r in kept_models}
        )

        missing = list((correlation or {}).get("missing_information") or [])
        alignment = (correlation or {}).get("evidence_alignment")
        if alignment != "consistent" and not any(
            "corroborating" in m.lower() for m in missing
        ):
            missing.append(_NO_EVIDENCE_NOTE)

        tx_type = (
            (context or {}).get("transaction_type")
            or (transaction or {}).get("type")
            or "unknown"
        )
        amount = (transaction or {}).get("amount")
        amount_txt = (
            f"{amount:,.2f}" if isinstance(amount, (int, float)) else "unknown"
        )
        pred_txt = (
            "FRAUD" if label == 1
            else ("LEGITIMATE" if label == 0 else "UNAVAILABLE")
        )
        indicator_names = (
            f" ({', '.join(i.indicator for i in indicator_models)})"
            if indicator_models
            else ""
        )
        summary = (
            f"Investigation {investigation_id} for transaction reference "
            f"{transaction_reference}: {tx_type} transaction of {amount_txt}. "
            f"Existing model prediction: {pred_txt}. "
            f"{len(indicator_models)} risk indicator(s) detected{indicator_names}. "
            f"Evidence: {len(kept_models)} corroborating chunk(s) from "
            f"{len(evidence_sources)} source(s); retrieval status "
            f"{retrieval_status}. Recommended action: {action} "
            f"(human review required: {needs_review})."
        )
        if validation_error:
            summary = (
                f"Investigation {investigation_id} could not fully run: "
                f"{validation_error}. No transaction analysis was "
                "performed; routed directly to the report for human "
                "review. " + summary
            )

        reasoning_parts = []
        notes = (correlation or {}).get("reasoning_notes")
        if notes:
            reasoning_parts.append(
                f"Evidence correlation (Llama 3.3 70B): {notes}"
            )
        else:
            reasoning_parts.append(
                "Evidence correlation (Llama 3.3 70B): unavailable "
                "(degraded or validation error); no LLM claims are "
                "included in this report."
            )
        reasoning_parts.append(
            "Deterministic guardrail: recommended_action derived from "
            "policy ("
            f"model_label={label}, "
            f"high_severity={sum(1 for i in indicator_models if i.severity == 'HIGH')}, "
            f"medium_severity={sum(1 for i in indicator_models if i.severity == 'MEDIUM')}, "
            f"retrieval_status={retrieval_status}, "
            f"supported_evidence={len(kept_models)}, "
            f"degraded={degraded or bool(validation_error)}). "
            "The agent does not approve or reject transactions and never "
            "claims fraud is confirmed."
        )
        if dropped:
            reasoning_parts.append(
                f"Evidence integrity: {dropped} LLM-proposed evidence "
                "reference(s) not present in the retrieved results were "
                "removed."
            )
        reasoning = " ".join(reasoning_parts)

        return InvestigationReport(
            investigation_id=investigation_id,
            transaction_reference=transaction_reference or "unknown",
            model_prediction=pred_model,
            risk_indicators=indicator_models,
            supporting_evidence=kept_models,
            evidence_sources=evidence_sources,
            missing_information=missing,
            investigation_summary=summary,
            reasoning=reasoning,
            confidence=confidence,
            recommended_action=action,
            requires_human_review=needs_review,
            degraded=degraded or bool(validation_error),
            retrieval_status=retrieval_status,
            prediction_status=prediction_status,
            degradation_reason=degradation_reason,
        )
    except Exception as exc:  # defensive — reporting must never crash
        return InvestigationReport(
            investigation_id=investigation_id,
            transaction_reference=transaction_reference or "unknown",
            model_prediction=ModelPrediction(label=None),
            investigation_summary=(
                "Investigation could not be completed: report assembly "
                "error."
            ),
            reasoning=f"report_assembly_error: {type(exc).__name__}",
            confidence=0.0,
            recommended_action="ESCALATE",
            requires_human_review=True,
            degraded=True,
            retrieval_status=retrieval_status,
            prediction_status=prediction_status,
            degradation_reason="report_assembly_error",
        )
