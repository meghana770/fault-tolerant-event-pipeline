"""
Test suite. Run with: pytest -v

Covers, per the assignment's testing priorities:
  normalization / validation / deduplication / retry safety /
  transaction rollback / concurrent duplicates / aggregation / filtering
plus session isolation (ownership/visibility boundary, not an event-type
restriction): same event content from two different sessions must both
be accepted independently, and each session's ledger/aggregation must
never include another session's rows.
"""
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import aggregate, db
from app.ingest import SimulatedFailure, ingest_event
from app.normalize import NormalizationError, normalize

SESSION_A = "session-A"
SESSION_B = "session-B"


@pytest.fixture(autouse=True)
def clean_db():
    db.reset_db()
    yield


# ---------------------- Normalization (session-agnostic, no change) ----------------------

def test_normalize_clean_payload():
    c = normalize("client_A", {"metric": "value", "amount": "1200", "timestamp": "2024/01/01"})
    assert c.client_id == "client_A"
    assert c.metric == "value"
    assert c.amount == 1200.0
    assert c.event_timestamp == "2024-01-01T00:00:00Z"


def test_normalize_aliased_field_names():
    c = normalize(None, {"source": "client_B", "metric_name": "purchase", "value": "84.50", "date": "01 Feb 2024"})
    assert c.client_id == "client_B"
    assert c.metric == "purchase"
    assert c.amount == 84.5


def test_normalize_extra_fields_are_ignored_not_rejected():
    c = normalize("client_A", {
        "metric": "signup", "amount": 999, "timestamp": "2024-04-10T10:00:00Z",
        "user_agent": "Mozilla/5.0", "campaign": "spring_launch",
    })
    assert c.amount == 999.0


def test_normalize_missing_amount_raises():
    with pytest.raises(NormalizationError):
        normalize("client_C", {"metric": "click", "timestamp": "2024-03-05"})


def test_normalize_missing_client_id_raises():
    with pytest.raises(NormalizationError):
        normalize(None, {"metric": "click", "amount": 1, "timestamp": "2024-03-05"})


def test_normalize_bad_timestamp_raises():
    with pytest.raises(NormalizationError):
        normalize("client_A", {"metric": "x", "amount": 1, "timestamp": "not-a-date"})


def test_normalize_non_numeric_amount_raises():
    with pytest.raises(NormalizationError):
        normalize("client_A", {"metric": "x", "amount": "not-a-number", "timestamp": "2024-01-01"})


def test_fingerprint_is_deterministic_for_same_content():
    c1 = normalize("client_A", {"metric": "x", "amount": "10", "timestamp": "2024-01-01"})
    c2 = normalize("client_A", {"metric": "x", "amount": 10, "timestamp": "2024-01-01T00:00:00Z"})
    assert c1.fingerprint == c2.fingerprint  # same logical event, different literal formatting


def test_fingerprint_differs_for_different_content():
    c1 = normalize("client_A", {"metric": "x", "amount": "10", "timestamp": "2024-01-01"})
    c2 = normalize("client_A", {"metric": "x", "amount": "11", "timestamp": "2024-01-01"})
    assert c1.fingerprint != c2.fingerprint


# ---------------------- Ingestion: accept / reject ----------------------

def test_ingest_valid_event_is_accepted():
    r = ingest_event(SESSION_A, "client_A", {"metric": "signup", "amount": 100, "timestamp": "2024-01-01"})
    assert r.status == "accepted"
    assert r.canonical_event_id is not None


def test_ingest_malformed_event_is_rejected_not_crashed():
    r = ingest_event(SESSION_A, "client_A", {"metric": "signup"})  # no amount, no timestamp
    assert r.status == "rejected"
    assert r.raw_event_id is not None  # still logged for audit


def test_rejected_event_does_not_appear_in_canonical_or_aggregates():
    ingest_event(SESSION_A, "client_A", {"metric": "signup"})
    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 0


# ---------------------- Idempotency / deduplication (within a session) ----------------------

def test_duplicate_event_is_not_double_counted():
    payload = {"metric": "signup", "amount": 50, "timestamp": "2024-01-01"}
    r1 = ingest_event(SESSION_A, "client_A", payload)
    r2 = ingest_event(SESSION_A, "client_A", payload)  # exact retry, same session
    assert r1.status == "accepted"
    assert r2.status == "duplicate"

    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 1
    assert agg["total_amount"] == 50


def test_duplicate_detected_even_with_different_literal_formatting():
    r1 = ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": "10", "timestamp": "2024-01-01"})
    r2 = ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 10.0, "timestamp": "2024-01-01T00:00:00Z"})
    assert r1.status == "accepted"
    assert r2.status == "duplicate"


def test_three_retries_of_same_event_still_count_once():
    payload = {"metric": "x", "amount": 7, "timestamp": "2024-02-02"}
    statuses = [ingest_event(SESSION_A, "client_A", payload).status for _ in range(3)]
    assert statuses == ["accepted", "duplicate", "duplicate"]
    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 1


def test_concurrent_duplicate_submissions_are_still_counted_once():
    """Fires the same event from multiple threads at once, all under the
    same session, to prove the UNIQUE constraint (not application logic)
    is what prevents double counting under a real race, not just
    sequential retries."""
    payload = {"metric": "race", "amount": 42, "timestamp": "2024-05-05"}
    results = []
    lock = threading.Lock()

    def worker():
        conn = db.get_conn()  # ensures a fresh thread-local connection
        r = ingest_event(SESSION_A, "client_A", payload)
        with lock:
            results.append(r.status)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert results.count("accepted") == 1
    assert results.count("duplicate") == 7

    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 1
    assert agg["total_amount"] == 42


# ---------------------- Session isolation ----------------------

def test_same_event_content_from_different_sessions_both_accepted():
    """The core of the new requirement: identical event content is not a
    cross-session duplicate. Two independent sessions submitting the exact
    same payload each get their own canonical event."""
    payload = {"metric": "signup", "amount": 99, "timestamp": "2024-07-01"}
    r1 = ingest_event(SESSION_A, "client_A", payload)
    r2 = ingest_event(SESSION_B, "client_A", payload)
    assert r1.status == "accepted"
    assert r2.status == "accepted"
    assert r1.fingerprint == r2.fingerprint  # same content -> same fingerprint...
    assert r1.canonical_event_id != r2.canonical_event_id  # ...but different rows, different sessions


def test_full_isolation_scenario_from_spec():
    """A: eventA -> accepted, eventA again -> duplicate, eventB -> accepted.
       B: eventA (same content as A's) -> accepted, eventC -> accepted.
    Then: A's aggregate excludes B/C, B's aggregate excludes A."""
    event_a = {"metric": "signup", "amount": 10, "timestamp": "2024-01-01"}
    event_b = {"metric": "purchase", "amount": 20, "timestamp": "2024-01-02"}
    event_c = {"metric": "click", "amount": 30, "timestamp": "2024-01-03"}

    r1 = ingest_event(SESSION_A, "client_A", event_a)
    r2 = ingest_event(SESSION_A, "client_A", event_a)  # retry, same session -> duplicate
    r3 = ingest_event(SESSION_A, "client_A", event_b)
    assert [r1.status, r2.status, r3.status] == ["accepted", "duplicate", "accepted"]

    r4 = ingest_event(SESSION_B, "client_A", event_a)  # same content, different session -> accepted
    r5 = ingest_event(SESSION_B, "client_A", event_c)
    assert [r4.status, r5.status] == ["accepted", "accepted"]

    agg_a = aggregate.get_aggregates(SESSION_A)
    agg_b = aggregate.get_aggregates(SESSION_B)

    assert agg_a["count"] == 2  # event_a + event_b, not event_c
    assert agg_a["total_amount"] == 30
    assert {m["metric"] for m in agg_a["by_metric"]} == {"signup", "purchase"}

    assert agg_b["count"] == 2  # event_a(copy) + event_c, not event_b
    assert agg_b["total_amount"] == 40
    assert {m["metric"] for m in agg_b["by_metric"]} == {"signup", "click"}


def test_raw_event_ledger_is_session_scoped():
    ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 1, "timestamp": "2024-01-01"})
    ingest_event(SESSION_B, "client_A", {"metric": "y", "amount": 2, "timestamp": "2024-01-01"})

    conn = db.get_conn()
    a_rows = conn.execute("SELECT * FROM raw_events WHERE session_id = ?", (SESSION_A,)).fetchall()
    b_rows = conn.execute("SELECT * FROM raw_events WHERE session_id = ?", (SESSION_B,)).fetchall()
    assert len(a_rows) == 1 and a_rows[0]["session_id"] == SESSION_A
    assert len(b_rows) == 1 and b_rows[0]["session_id"] == SESSION_B


def test_concurrent_same_event_different_sessions_each_accepted_once():
    """Race two sessions at the identical payload simultaneously: each
    session must land exactly one accepted row (proving the composite
    (session_id, fingerprint) constraint, not a global one)."""
    payload = {"metric": "race", "amount": 5, "timestamp": "2024-08-01"}
    results = []
    lock = threading.Lock()

    def worker(session_id):
        db.get_conn()
        r = ingest_event(session_id, "client_A", payload)
        with lock:
            results.append((session_id, r.status))

    threads = []
    for _ in range(4):
        threads.append(threading.Thread(target=worker, args=(SESSION_A,)))
        threads.append(threading.Thread(target=worker, args=(SESSION_B,)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    a_statuses = [s for sid, s in results if sid == SESSION_A]
    b_statuses = [s for sid, s in results if sid == SESSION_B]
    assert a_statuses.count("accepted") == 1 and a_statuses.count("duplicate") == 3
    assert b_statuses.count("accepted") == 1 and b_statuses.count("duplicate") == 3

    assert aggregate.get_aggregates(SESSION_A)["count"] == 1
    assert aggregate.get_aggregates(SESSION_B)["count"] == 1


# ---------------------- Failure handling / rollback ----------------------

def test_simulated_failure_leaves_no_canonical_row():
    payload = {"metric": "x", "amount": 5, "timestamp": "2024-01-01"}
    with pytest.raises(SimulatedFailure):
        ingest_event(SESSION_A, "client_A", payload, simulate_failure=True)

    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 0


def test_simulated_failure_leaves_no_raw_row_either():
    """The transaction is rolled back wholesale -- proving partial state
    (raw logged but canonical missing) can't happen."""
    payload = {"metric": "x", "amount": 5, "timestamp": "2024-01-01"}
    with pytest.raises(SimulatedFailure):
        ingest_event(SESSION_A, "client_A", payload, simulate_failure=True)

    conn = db.get_conn()
    count = conn.execute("SELECT COUNT(*) c FROM raw_events").fetchone()["c"]
    assert count == 0


def test_retry_after_simulated_failure_succeeds_exactly_once():
    payload = {"metric": "x", "amount": 5, "timestamp": "2024-01-01"}
    with pytest.raises(SimulatedFailure):
        ingest_event(SESSION_A, "client_A", payload, simulate_failure=True)

    r = ingest_event(SESSION_A, "client_A", payload, simulate_failure=False)
    assert r.status == "accepted"

    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 1
    assert agg["total_amount"] == 5


def test_retry_after_failure_then_repeat_is_duplicate():
    """Retry after failure -> accepted; submitting it again after that -> duplicate."""
    payload = {"metric": "x", "amount": 5, "timestamp": "2024-01-01"}
    with pytest.raises(SimulatedFailure):
        ingest_event(SESSION_A, "client_A", payload, simulate_failure=True)

    r1 = ingest_event(SESSION_A, "client_A", payload)
    r2 = ingest_event(SESSION_A, "client_A", payload)
    assert r1.status == "accepted"
    assert r2.status == "duplicate"


# ---------------------- Aggregation & filtering (within a session) ----------------------

def test_aggregation_totals_across_clients():
    ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 10, "timestamp": "2024-01-01"})
    ingest_event(SESSION_A, "client_B", {"metric": "x", "amount": 20, "timestamp": "2024-01-02"})
    agg = aggregate.get_aggregates(SESSION_A)
    assert agg["count"] == 2
    assert agg["total_amount"] == 30


def test_aggregation_filter_by_client():
    ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 10, "timestamp": "2024-01-01"})
    ingest_event(SESSION_A, "client_B", {"metric": "x", "amount": 20, "timestamp": "2024-01-02"})
    agg = aggregate.get_aggregates(SESSION_A, client_id="client_A")
    assert agg["count"] == 1
    assert agg["total_amount"] == 10


def test_aggregation_filter_by_time_range():
    ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 10, "timestamp": "2024-01-01"})
    ingest_event(SESSION_A, "client_A", {"metric": "x", "amount": 20, "timestamp": "2024-06-01"})
    agg = aggregate.get_aggregates(SESSION_A, start="2024-03-01T00:00:00Z", end="2024-12-31T00:00:00Z")
    assert agg["count"] == 1
    assert agg["total_amount"] == 20


def test_aggregation_by_metric_breakdown():
    ingest_event(SESSION_A, "client_A", {"metric": "signup", "amount": 10, "timestamp": "2024-01-01"})
    ingest_event(SESSION_A, "client_A", {"metric": "purchase", "amount": 20, "timestamp": "2024-01-02"})
    agg = aggregate.get_aggregates(SESSION_A)
    metrics = {row["metric"]: row["total"] for row in agg["by_metric"]}
    assert metrics == {"signup": 10, "purchase": 20}


# ---------------------- Migration safety ----------------------

def test_migration_preserves_pre_existing_rows_without_session_id():
    """Simulates a database created by the pre-session-scoping schema
    (global UNIQUE on fingerprint, no session_id column) and verifies
    init_db() upgrades it in place without losing data."""
    conn = db.get_conn()
    conn.executescript(
        "DROP TABLE IF EXISTS canonical_events; DROP TABLE IF EXISTS raw_events;"
    )
    conn.executescript("""
        CREATE TABLE raw_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT,
            raw_payload TEXT NOT NULL,
            fingerprint TEXT,
            status TEXT NOT NULL,
            reject_reason TEXT,
            received_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
        );
        CREATE TABLE canonical_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            raw_event_id INTEGER NOT NULL REFERENCES raw_events(id),
            client_id TEXT NOT NULL,
            metric TEXT NOT NULL,
            amount REAL NOT NULL,
            event_timestamp TEXT NOT NULL,
            fingerprint TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
        );
    """)
    conn.execute(
        "INSERT INTO raw_events (id, source, raw_payload, fingerprint, status) VALUES (1, 'client_A', '{}', 'fp1', 'accepted')"
    )
    conn.execute(
        "INSERT INTO canonical_events (id, raw_event_id, client_id, metric, amount, event_timestamp, fingerprint) "
        "VALUES (1, 1, 'client_A', 'legacy_metric', 42, '2024-01-01T00:00:00Z', 'fp1')"
    )

    db.init_db()  # should migrate in place, not wipe

    raw_count = conn.execute("SELECT COUNT(*) c FROM raw_events").fetchone()["c"]
    canon_row = conn.execute("SELECT * FROM canonical_events WHERE id = 1").fetchone()
    assert raw_count == 1
    assert canon_row["client_id"] == "client_A"
    assert canon_row["session_id"] == "legacy"

    # And the new composite constraint is active going forward.
    r = ingest_event("brand-new-session", "client_A", {"metric": "legacy_metric", "amount": 42, "timestamp": "2024-01-01"})
    assert r.status == "accepted"  # different session, same content -> not a duplicate of the legacy row
