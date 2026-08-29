"""
Ingestion service -- the piece that ties normalization to persistence
under an explicit transaction boundary.

Transaction boundary, spelled out (this is the crux of the assignment):

    BEGIN
        INSERT raw_events (always -- audit trail of every attempt, tagged with session_id)
        [normalize]
        [SIMULATE FAILURE POINT -- if requested, raise here, before commit]
        INSERT canonical_events ((session_id, fingerprint) UNIQUE constraint enforced by SQLite)
    COMMIT / ROLLBACK

session_id is an ownership/visibility boundary only -- it never changes what
a client is allowed to submit. It is threaded through untouched from the
caller (the anonymous cookie session) straight into both inserts, and into
the dedup key.

- If the process dies or an exception is raised at any point BEFORE COMMIT,
  SQLite rolls the whole transaction back automatically -- the raw_events
  row and the canonical_events row both vanish as if the request never
  happened. Nothing is half-written. The client sees a failure and, being
  an unreliable client, retries. The retry runs the exact same transaction
  from scratch and succeeds normally. No data lost, nothing double-counted.
- If the write reaches COMMIT and the DB confirms it, the event is durably
  processed. If the *client* never saw the success response (e.g. the
  response was lost on the way back, not the write itself) and retries
  anyway, the retry normalizes to the same fingerprint, the UNIQUE
  constraint on (session_id, fingerprint) rejects the second INSERT,
  and we report it back as a duplicate rather than a fresh success.
  Same session + same event + retry = one canonical event, by
  construction, not by best-effort application logic. A different session
  submitting the identical event content is a different dedup key entirely
  and is accepted independently.
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass

from . import db
from .normalize import NormalizationError, normalize, safe_fingerprint_for_raw


class SimulatedFailure(Exception):
    """Raised deliberately when the client asks us to simulate a mid-request
    DB failure, so we can demonstrate/prove retry-safety end to end."""


@dataclass
class IngestResult:
    status: str          # 'accepted' | 'duplicate' | 'rejected' | 'simulated_failure'
    detail: str
    raw_event_id: int | None = None
    canonical_event_id: int | None = None
    fingerprint: str | None = None


def ingest_event(session_id: str, source_hint: str | None, payload: dict, simulate_failure: bool = False) -> IngestResult:
    conn = db.get_conn()
    raw_json = json.dumps(payload)

    try:
        conn.execute("BEGIN IMMEDIATE")

        # Step 1: always log the raw, untouched payload first, tagged with
        # the owning session. This row is written provisionally inside the
        # transaction -- if we roll back, it disappears too, so a failed
        # attempt never pollutes the audit log with a phantom "accepted"
        # row while leaving no canonical row.
        cur = conn.execute(
            "INSERT INTO raw_events (session_id, source, raw_payload, status) VALUES (?, ?, ?, ?)",
            (session_id, source_hint, raw_json, "pending"),
        )
        raw_id = cur.lastrowid

        # Step 2: normalize. Failures here are the client's fault (bad data),
        # not a system failure -- we still want to KEEP the raw row and commit
        # it as 'rejected', for visibility, rather than rolling back and
        # losing the audit trail of what was rejected and why.
        try:
            canonical = normalize(source_hint, payload)
        except NormalizationError as e:
            conn.execute(
                "UPDATE raw_events SET status = ?, reject_reason = ?, fingerprint = ? WHERE id = ?",
                ("rejected", str(e), safe_fingerprint_for_raw(source_hint, payload), raw_id),
            )
            conn.execute("COMMIT")
            return IngestResult(status="rejected", detail=str(e), raw_event_id=raw_id)

        # Step 3: the simulated failure point -- deliberately placed AFTER
        # normalization/validation succeeded but BEFORE the canonical write
        # commits, matching the exact scenario in the assignment ("event
        # validated, then DB write fails"). Anything written so far in this
        # transaction (the raw_events insert) is rolled back automatically.
        if simulate_failure:
            conn.execute("ROLLBACK")
            raise SimulatedFailure(
                "Simulated DB failure after validation, before commit. "
                "Transaction rolled back -- no raw or canonical row persisted."
            )

        # Step 4: attempt the canonical insert. The UNIQUE constraint on
        # (session_id, fingerprint) is the actual deduplication mechanism --
        # enforced by SQLite, not by an application-level 'SELECT ... then
        # INSERT', which would have a race window between two concurrent
        # retries. Scoping the constraint by session_id means the exact
        # same event content submitted by a different session is a
        # different key entirely and is accepted, not deduplicated away.
        try:
            cur2 = conn.execute(
                """INSERT INTO canonical_events
                   (raw_event_id, session_id, client_id, metric, amount, event_timestamp, fingerprint)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (raw_id, session_id, canonical.client_id, canonical.metric, canonical.amount,
                 canonical.event_timestamp, canonical.fingerprint),
            )
            conn.execute(
                "UPDATE raw_events SET status = ?, fingerprint = ? WHERE id = ?",
                ("accepted", canonical.fingerprint, raw_id),
            )
            conn.execute("COMMIT")
            return IngestResult(
                status="accepted",
                detail="Event normalized and persisted.",
                raw_event_id=raw_id,
                canonical_event_id=cur2.lastrowid,
                fingerprint=canonical.fingerprint,
            )
        except sqlite3.IntegrityError as exc:
            # Only the (session_id, fingerprint) UNIQUE constraint means
            # "duplicate". SQLite's message for a composite unique-index
            # violation still lists 'canonical_events.fingerprint' among
            # the offending columns, so this substring check still isolates
            # it correctly. Other integrity failures are real database
            # errors and must roll back rather than being misreported as
            # idempotent no-ops.
            if "canonical_events.fingerprint" not in str(exc):
                raise

            # Same session already has this fingerprint -> this is a
            # retry/duplicate of an event this session already committed.
            # We still commit the raw_events row (marked 'duplicate') for
            # audit visibility, but we do NOT touch canonical_events, so
            # aggregation totals are unaffected -- no double counting.
            # A different session with the identical event content never
            # reaches this branch: its (session_id, fingerprint) pair is
            # unique, so its INSERT succeeds as a fresh 'accepted' event.
            conn.execute(
                "UPDATE raw_events SET status = ?, fingerprint = ? WHERE id = ?",
                ("duplicate", canonical.fingerprint, raw_id),
            )
            conn.execute("COMMIT")
            return IngestResult(
                status="duplicate",
                detail="Event already processed previously (idempotent no-op).",
                raw_event_id=raw_id,
                fingerprint=canonical.fingerprint,
            )

    except SimulatedFailure:
        raise
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.OperationalError:
            pass
        raise
