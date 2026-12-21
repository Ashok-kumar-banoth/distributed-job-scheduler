# Architecture and invariants

```mermaid
flowchart LR
 UI[React console] -->|HTTP JSON + bearer| API[Express API]
 API -->|parameterized SQL| DB[(PostgreSQL)]
 W1[Worker process A / async slots] <-->|claim renew complete| DB
 W2[Worker process B / async slots] <-->|claim renew complete| DB
 W1 -->|safe handlers| H1[echo digest delay fail]
 W2 --> H2[same registered handlers]
 DB --- S[schedules / jobs / attempts / workers / accounts]
```

## Persistence and coordination
Accounts own jobs and schedules. Each schedule can generate many jobs; each job owns monotonic attempt rows. Workers have unique process-instance IDs and heartbeat records. Unique owner/key and schedule/tick constraints prevent duplicate durable records, while a short account row lock serializes idempotent submission across both resource types. Job state has check constraints requiring complete lease fields exactly for running jobs and completion timestamps for terminal states. Foreign keys avoid orphan records. JSON payload and result are intentional bounded task-specific attributes.

Claim at READ COMMITTED selects one eligible queued row with FOR UPDATE SKIP LOCKED, ordered by policy, and updates it in the same transaction. It increments both the lifetime sequence and cycle attempt budget, writes a random lease token with deadline and inserts an attempt. Commit before I/O. Failures roll back the entire event. Row locks are not held while executing tasks. SKIP LOCKED avoids convoying but does not guarantee strict global order under simultaneous claim transactions. All workers should use the same policy. Priority 9 is highest; tie-breakers are available_at, created_at, UUID. FIFO is by eligibility time, not submission alone. No fairness aging; a production queue could reserve weighted slots or boost priority with age.

```mermaid
stateDiagram-v2
 [*] --> queued
 queued --> running: atomic claim
 queued --> cancelled
 running --> succeeded: fenced commit
 running --> queued: retryable failure / lease expiry / timeout
 running --> failed: attempts exhausted
 running --> cancelled
 failed --> queued: manual retry
```

A worker reports heartbeat independently of job leases. Each active slot renews its own lease every lease/3; renewals and completion acquire the row lock and recheck database clock, state and token. Deadline is independent of lease. Expired leases or deadlines are selected by competing reapers, with SKIP LOCKED, and attempts are marked lost or timeout. An expired token cannot complete, even before the reaper runs. Cancel obtains the same row lock, marks cancelled and clears token; cooperative work aborts on next rejected renewal (or local timeout). Success and cancellation are serialized; whichever transaction wins defines the durable state. Manual retry only on failed jobs resets cycle_attempts but retains attempt_seq/history. Backoff is min(60000, base_ms * 2^(cycle_attempts-1)); deterministic without jitter for reproducibility, synchronized retry storms are a limitation.

Recurring generation locks due schedule rows, inserts one unique (schedule_id, scheduled_tick) occurrence and advances next_at to the first phase-aligned tick strictly after database time, atomically. Downtime coalesces missed ticks instead of replaying all of them. Stop recurrence prevents future materialization; already-created jobs are independent. Concurrent occurrences may overlap.

## Distributed guarantees
The database is authoritative and durable assuming committed WAL and a functioning primary. Process instances are stateless except in-flight work. Ambiguous commit responses are resolved by resubmission with the same idempotency key. Reclaim can repeat handler invocation if the original executes before losing its lease. Only one current token may publish a result; no claim of exactly-once invocation or external side effects. Pure handlers are repeatable and result updates/attempt outcomes share a transaction. For external systems introduce idempotency keys supported by the receiver or transactional outbox, recognizing delivery remains at least once and dedup requires durable recipient state. Bounded retry may ultimately fail rather than execute successfully.

## Operational design and threat model
Express listens on loopback; Helmet, body limit, UUID and task validation, parameterized values, opaque token hashes, roles and ownership. Tokens are provisioned via environment, not committed; secure random high entropy is required. Requests log method/path/request id/status/duration, not token or payload. Failed-auth throttling is bounded and per-process, not a production abuse defense. No user-supplied SQL, shell or executable source. Do not deploy without TLS, secrets management, audited auth, quotas, DB roles, backups, observability and retention. API and workers share the DB credential in this local demonstration. API metrics are lifetime job and attempt counts, not time-series or SLIs. Worker active count uses 10s freshness heuristic. Pools are per process, 24 connections max; large worker counts need explicit pool sizing. CPU-intensive handlers should use threads/processes, not block the event loop. Shutdown is cooperative, DB loss delays recovery, and process pauses can cause false lease loss. No hard realtime or multi-primary support.

## Indexes and query tradeoffs
Partial indexes for ready-state priority and FIFO ordering, running deadlines/leases, and active recurring rows; account recent index supports list. PostgreSQL can choose a sort or scan depending on eligibility and distribution. Frequent updates cause MVCC dead tuples and index churn; tune vacuum, partitions, archival and pool limits for long-running queues. Benchmark uses a controlled 10K row fixture, not a production plan guarantee.

## Comparison to previous portfolio
KnowledgeOS uses durable checkpoints for multi-stage LLM workflows with citation and approval gates. Dispatch implements a general competing consumer queue in PostgreSQL with standalone worker processes and timing policies. Online Judge executes code in subprocesses, Dispatch never executes user code. TutorLac is CRUD/CRM and role-based dashboards; booking protects contested inventory with transaction locks. Dispatch tests lease expiry, fencing, recurring ticks, scheduling latency and attempt persistence rather than those domains.
