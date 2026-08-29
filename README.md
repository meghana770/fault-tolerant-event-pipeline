# Signal — Fault-Tolerant Data Processing System

## 1. What assumptions did you make?

- No client is guaranteed to provide a unique event ID, so event identity is derived from normalized content: client, metric, amount, and event timestamp. Two genuinely distinct events with identical values are therefore indistinguishable from a retry; this is an explicit limitation of the input contract.
- Normalization uses a shared alias set for common field-name drift rather than hardcoded client-specific branches. Unknown extra fields are tolerated and ignored. A per-client mapping/configuration table would be the next step if onboarding many evolving clients became a requirement.
- An event is valid only when the fields required for canonical aggregation (client, metric, numeric amount, parseable timestamp) can be resolved. Amount is stored as a general numeric measure; real financial data would need an explicit precision/currency policy.
- Failed database transactions are rolled back completely. A request that fails before commit therefore leaves no persisted raw or canonical row; successfully committed requests remain durable even if the client loses the response and retries.

## 2. How does your system prevent double counting?

The normalized event is converted into a deterministic SHA-256 fingerprint. The fingerprint is protected by a database-level `UNIQUE` constraint on `(session_id, fingerprint)` in `canonical_events`. The database, rather than an application-level check-then-insert, is the final authority. This closes the race window when concurrent retries arrive at the same time: only one canonical insert can succeed per session; later attempts from that same session become idempotent duplicates. Aggregation reads only `canonical_events`, scoped to the caller's session, so duplicate attempts and rejected events cannot change totals — and one session's rows never contribute to another's.

`session_id` is an anonymous per-browser identity (issued via an HttpOnly cookie on first contact, no login) that acts purely as an ownership/visibility boundary — it never restricts what a session can submit. It's *part of the uniqueness key*, not just a display filter: the identical event content submitted by two different sessions is two independent events, each accepted on its own.

The fingerprint is based on normalized content, so equivalent representations such as a numeric amount versus the same amount encoded as a string, or different timestamp formats that normalize to the same instant, produce the same identity. Because the source contract provides no guaranteed unique event ID, content-based identity cannot distinguish two legitimate events with exactly the same identifying values; that trade-off is explicit rather than hidden.

## 3. What happens if the database fails mid-request?

Ingestion uses one explicit SQLite transaction. The raw request is inserted provisionally, normalization/validation is performed, and the canonical insert is attempted before `COMMIT`. If a database error occurs before commit, the transaction is rolled back, so there is no half-written raw/canonical state. The client receives a failure and can safely retry.

The UI can deliberately simulate a database failure after validation and before the canonical write; tests verify that the rollback leaves zero persisted rows. If a different failure occurs after a successful commit but before the client receives the response, a retry produces the same fingerprint and hits the `UNIQUE` constraint, so the event is reported as a duplicate instead of being counted twice.

## 4. What would break first at scale?

**SQLite writer contention would break first.** SQLite is intentionally used here to keep the assignment a single-process, zero-infrastructure monolith, but it serializes writes. At higher ingestion concurrency, database write throughput becomes the first bottleneck. The natural evolution is PostgreSQL with the same core transactional and uniqueness model.

Next, the append-only raw-event table would grow without bound, so production would need retention/archival or partitioning. Live aggregation over a growing canonical table would eventually become expensive, so higher scale would justify indexed read models or pre-aggregated rollups. Finally, storing every raw JSON payload in the hot relational database increases storage pressure; high-volume systems could move older payloads to cheaper object storage while retaining references in SQL.
