"""
Database layer.

Design notes (see README for full reasoning):
- SQLite chosen for zero-setup local dev (single file, no server, no Docker).
  Swapping to Postgres later only means changing the connection string +
  a couple of dialect-specific column types; the schema/logic is portable.
- Two tables, deliberately kept separate:
    raw_events        -> audit record for every request whose transaction
                          successfully commits (accepted, rejected, or duplicate).
    canonical_events   -> normalized, validated, deduplicated data. This is
                          the ONLY table aggregation queries read from.
- Idempotency is enforced with a UNIQUE constraint on (session_id, fingerprint)
  at the DATABASE level, not in application code. Application-level checks
  ("SELECT then INSERT if not exists") are vulnerable to a race between two
  concurrent retries of the same event; a DB-level UNIQUE constraint is not.
- session_id scopes both ownership/visibility (which anonymous browser a row
  belongs to) AND the uniqueness boundary: the same event content submitted
  by two different sessions is two independent, unrelated events -- each
  session gets its own dedup space. This is why the UNIQUE constraint is
  composite (session_id, fingerprint) rather than fingerprint alone.
"""
import sqlite3
import threading
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "data.db"

_local = threading.local()


def get_conn() -> sqlite3.Connection:
    """One connection per thread (SQLite connections aren't thread-safe to share)."""
    if not hasattr(_local, "conn"):
        conn = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        # WAL mode allows readers to continue while a writer is active; SQLite
        # still serializes writers, which is the first scaling limit documented
        # in the README.
        conn.execute("PRAGMA journal_mode = WAL")
        _local.conn = conn
    return _local.conn


SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id      TEXT NOT NULL,       -- anonymous per-browser session; ownership/visibility boundary only
    source          TEXT,               -- as claimed by the client, unvalidated
    raw_payload     TEXT NOT NULL,       -- exact JSON body as received, untouched
    fingerprint     TEXT,                -- NULL if we couldn't compute one (payload too broken)
    status          TEXT NOT NULL,       -- 'accepted' | 'duplicate' | 'rejected' | 'simulated_failure'
    reject_reason   TEXT,                -- populated when status = 'rejected'
    received_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

-- Canonical / normalized events. This is the single source of truth for
-- aggregation. (session_id, fingerprint) is UNIQUE => the database itself
-- refuses a second insert of the same logical event *within the same
-- session*, no matter how many times a client retries or how many requests
-- arrive concurrently -- while the identical event content submitted by a
-- different session is independently accepted (no cross-session dedup).
CREATE TABLE IF NOT EXISTS canonical_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    raw_event_id    INTEGER NOT NULL REFERENCES raw_events(id),
    session_id      TEXT NOT NULL,
    client_id       TEXT NOT NULL,
    metric          TEXT NOT NULL,
    amount          REAL NOT NULL,
    event_timestamp TEXT NOT NULL,       -- ISO-8601 UTC
    fingerprint     TEXT NOT NULL,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_canonical_session_fingerprint
    ON canonical_events (session_id, fingerprint);

CREATE INDEX IF NOT EXISTS idx_canonical_session_client_time
    ON canonical_events (session_id, client_id, event_timestamp);

CREATE INDEX IF NOT EXISTS idx_canonical_metric
    ON canonical_events (metric);

CREATE INDEX IF NOT EXISTS idx_raw_session
    ON raw_events (session_id, id);
"""


def _column_names(conn: sqlite3.Connection, table: str) -> set[str]:
    return {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _migrate_add_session_id(conn: sqlite3.Connection):
    """
    Additive, data-preserving migration for databases created before
    session scoping existed. Never drops rows.

    raw_events: just needs a new nullable-then-backfilled column -- no
    constraint on it before, so a plain ALTER TABLE is enough.

    canonical_events: previously had a single-column UNIQUE constraint on
    fingerprint baked into the table definition. SQLite can't drop/alter a
    column constraint in place, and that global-uniqueness constraint is
    exactly what must change (two different sessions submitting the same
    event content must both be accepted). So we rebuild the table under
    the new schema and copy every existing row across, tagging pre-existing
    data with a fixed 'legacy' session id so it isn't lost or silently
    reassigned to whichever browser happens to load next.
    """
    tables = {r["name"] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()}

    if "raw_events" in tables and "session_id" not in _column_names(conn, "raw_events"):
        conn.execute("ALTER TABLE raw_events ADD COLUMN session_id TEXT")
        conn.execute("UPDATE raw_events SET session_id = 'legacy' WHERE session_id IS NULL")

    if "canonical_events" in tables and "session_id" not in _column_names(conn, "canonical_events"):
        conn.execute("ALTER TABLE canonical_events RENAME TO canonical_events_legacy")
        conn.execute("""
            CREATE TABLE canonical_events (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                raw_event_id    INTEGER NOT NULL REFERENCES raw_events(id),
                session_id      TEXT NOT NULL,
                client_id       TEXT NOT NULL,
                metric          TEXT NOT NULL,
                amount          REAL NOT NULL,
                event_timestamp TEXT NOT NULL,
                fingerprint     TEXT NOT NULL,
                created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            )
        """)
        conn.execute("""
            INSERT INTO canonical_events
                (id, raw_event_id, session_id, client_id, metric, amount, event_timestamp, fingerprint, created_at)
            SELECT id, raw_event_id, 'legacy', client_id, metric, amount, event_timestamp, fingerprint, created_at
            FROM canonical_events_legacy
        """)
        conn.execute("DROP TABLE canonical_events_legacy")


def init_db():
    conn = get_conn()
    # Migration runs in its own explicit transaction. executescript() below
    # always implicitly commits before it runs (a Python sqlite3 module
    # quirk), so it can't be nested inside this BEGIN/COMMIT -- it's run
    # separately afterward. CREATE TABLE/INDEX IF NOT EXISTS in SCHEMA are
    # no-ops once the migration has already brought an old DB up to date.
    conn.execute("BEGIN")
    try:
        _migrate_add_session_id(conn)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    conn.executescript(SCHEMA)


def reset_db():
    """Used by tests to start from a clean slate."""
    conn = get_conn()
    conn.executescript(
        "DROP TABLE IF EXISTS canonical_events; "
        "DROP TABLE IF EXISTS canonical_events_legacy; "
        "DROP TABLE IF EXISTS raw_events;"
    )
    conn.executescript(SCHEMA)
