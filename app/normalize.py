"""
Normalization layer.

Lives entirely separate from ingestion (the API layer) and persistence
(db.py), so it can be unit-tested in isolation and reused if a future
channel (batch import, webhook, CLI) needs the same rules.

Strategy: field-name aliasing + type coercion, not a rigid schema.
Clients "do not follow a strict schema" and "change formats without
notice" (per the assignment), so validation must be permissive about
*shape* (unknown extra fields are ignored, not rejected) but strict
about the handful of things aggregation actually depends on:
a resolvable client id, metric name, numeric amount, and parseable timestamp.

Configurability: the alias lists below are the "configuration". In a
real system these would move to a per-client config table so new
clients can be onboarded without a code change -- deliberately not
built here since the assignment asks us not to hardcode client-specific
*logic*, not client-specific *field names*, and a config table is out
of scope for a 60-minute core exercise. Noted as a next step in README.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from dateutil import parser as dateparser

# Field-name aliases we're willing to recognize, in priority order.
CLIENT_ID_KEYS = ["client_id", "source", "client", "source_id"]
METRIC_KEYS = ["metric", "metric_name", "type", "event_type"]
AMOUNT_KEYS = ["amount", "value", "amt", "count"]
TIMESTAMP_KEYS = ["timestamp", "time", "ts", "occurred_at", "date"]


class NormalizationError(ValueError):
    """Raised when a raw event can't be turned into a canonical event."""


@dataclass
class CanonicalEvent:
    client_id: str
    metric: str
    amount: float
    event_timestamp: str  # ISO-8601 UTC, e.g. 2024-01-01T00:00:00Z
    fingerprint: str


def _first_present(d: dict, keys: list[str]) -> Any:
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return None


def _coerce_amount(raw: Any) -> float:
    if isinstance(raw, bool):
        raise NormalizationError("amount must be numeric, got boolean")
    if isinstance(raw, (int, float)):
        return float(raw)
    if isinstance(raw, str):
        cleaned = raw.strip().replace(",", "")
        try:
            return float(cleaned)
        except ValueError:
            raise NormalizationError(f"amount '{raw}' is not numeric")
    raise NormalizationError(f"amount has unsupported type {type(raw).__name__}")


def _coerce_timestamp(raw: Any) -> str:
    if raw is None:
        raise NormalizationError("timestamp missing")
    try:
        # dateutil handles "2024/01/01", "2024-01-01", "01 Jan 2024", epoch-like
        # strings, etc. -- the realistic spread of formats different clients emit.
        dt = dateparser.parse(str(raw))
    except (ValueError, OverflowError):
        raise NormalizationError(f"timestamp '{raw}' is not parseable")
    if dt is None:
        raise NormalizationError(f"timestamp '{raw}' is not parseable")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + "Z"


def compute_fingerprint(client_id: str, metric: str, amount: float, event_timestamp: str) -> str:
    """
    Deterministic identity for an event, used as the idempotency key.

    We deliberately do NOT use a client-supplied ID (none is guaranteed to
    exist) and do NOT use server-side receipt time (that's different on
    every retry by definition). Instead we hash the normalized *content*
    of the event. Two requests that normalize to the same
    (client, metric, amount, timestamp) are treated as the same logical
    event -- which is the best available notion of identity given the
    constraints, and is stated as a known limitation in the README
    (a client emitting two genuinely distinct events with identical
    values at the same timestamp is indistinguishable from a retry).
    """
    basis = f"{client_id}|{metric}|{amount}|{event_timestamp}"
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()


def normalize(source_hint: str | None, payload: dict) -> CanonicalEvent:
    if not isinstance(payload, dict):
        raise NormalizationError("payload must be a JSON object")

    client_id = _first_present(payload, CLIENT_ID_KEYS) or source_hint
    if not client_id:
        raise NormalizationError("could not resolve a client id from payload or 'source'")
    client_id = str(client_id).strip()

    metric = _first_present(payload, METRIC_KEYS)
    if not metric:
        raise NormalizationError("could not resolve a metric name")
    metric = str(metric).strip()

    amount_raw = _first_present(payload, AMOUNT_KEYS)
    if amount_raw is None:
        raise NormalizationError("could not resolve an amount")
    amount = _coerce_amount(amount_raw)

    ts_raw = _first_present(payload, TIMESTAMP_KEYS)
    event_timestamp = _coerce_timestamp(ts_raw)

    fingerprint = compute_fingerprint(client_id, metric, amount, event_timestamp)

    return CanonicalEvent(
        client_id=client_id,
        metric=metric,
        amount=amount,
        event_timestamp=event_timestamp,
        fingerprint=fingerprint,
    )


def safe_fingerprint_for_raw(source_hint: str | None, payload: Any) -> str | None:
    """Best-effort fingerprint for logging even when full normalization fails,
    so the raw_events audit log can still show *something* for duplicate
    detection on the failed-events view. Falls back to a hash of the raw
    body if normalization can't succeed."""
    try:
        return normalize(source_hint, payload).fingerprint
    except Exception:
        try:
            blob = json.dumps(payload, sort_keys=True, default=str)
        except Exception:
            blob = str(payload)
        return "raw:" + hashlib.sha256((str(source_hint) + blob).encode()).hexdigest()
