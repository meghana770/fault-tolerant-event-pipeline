"""
Aggregation -- deliberately its own module with zero knowledge of ingestion
internals. It only ever reads canonical_events, which is guaranteed
duplicate-free per session by the UNIQUE (session_id, fingerprint)
constraint, so aggregation is consistent "for free": there is no separate
dedup step needed at query time, and no risk of retries or failed attempts
skewing totals, because those never made it into canonical_events in the
first place.

session_id is always required and always the first WHERE clause: this is
what makes aggregation session-scoped (one anonymous browser's totals never
include another's), on top of whatever client/time filters the caller adds.

Extensibility: filters are additive WHERE clauses; adding a new grouping
dimension (e.g. by metric) later is a one-line change, not a rewrite.
"""
from __future__ import annotations

from . import db


def get_aggregates(session_id: str, client_id: str | None = None, start: str | None = None, end: str | None = None) -> dict:
    conn = db.get_conn()
    where = ["session_id = ?"]
    params: list = [session_id]
    if client_id:
        where.append("client_id = ?")
        params.append(client_id)
    if start:
        where.append("event_timestamp >= ?")
        params.append(start)
    if end:
        where.append("event_timestamp <= ?")
        params.append(end)
    clause = ("WHERE " + " AND ".join(where)) if where else ""

    totals_row = conn.execute(
        f"SELECT COUNT(*) as count, COALESCE(SUM(amount), 0) as total, "
        f"COALESCE(AVG(amount), 0) as avg_amount FROM canonical_events {clause}",
        params,
    ).fetchone()

    by_client = conn.execute(
        f"""SELECT client_id, COUNT(*) as count, COALESCE(SUM(amount),0) as total
            FROM canonical_events {clause}
            GROUP BY client_id ORDER BY total DESC""",
        params,
    ).fetchall()

    by_metric = conn.execute(
        f"""SELECT metric, COUNT(*) as count, COALESCE(SUM(amount),0) as total
            FROM canonical_events {clause}
            GROUP BY metric ORDER BY total DESC""",
        params,
    ).fetchall()

    return {
        "count": totals_row["count"],
        "total_amount": totals_row["total"],
        "avg_amount": round(totals_row["avg_amount"], 4),
        "by_client": [dict(r) for r in by_client],
        "by_metric": [dict(r) for r in by_metric],
    }
