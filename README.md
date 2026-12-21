# Dispatch — Distributed Job Scheduler

Persistent PostgreSQL-backed job queue with independent competing workers and a React operations console. An SDE portfolio project focused on database concurrency, scheduling and recovery rather than arbitrary code execution or AI orchestration.

## Run locally (PowerShell)

Node 24 and Docker Compose for PostgreSQL 16. Clone, then:

```powershell
git clone https://github.com/Ashok-kumar-banoth/distributed-job-scheduler.git
cd distributed-job-scheduler
npm ci
docker compose up -d --wait
$env:ADMIN_TOKEN = node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
$env:OPERATOR_TOKEN = node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
npm run migrate
npm run build
npm start
```

Open http://127.0.0.1:3000 and paste either token (retrieve with `$env:ADMIN_TOKEN` from the same terminal before starting). Do not publish tokens. In **two separate terminals**, in the repo directory:

```powershell
$env:WORKER_CONCURRENCY = "4"
$env:SCHEDULING_POLICY = "priority"
npm run worker
```

Use the same DATABASE_URL in all processes (default local Docker URL). Use Ctrl+C to stop workers gracefully: no new claims after shutdown is observed; in-flight cooperative tasks finish or reach timeout. On Linux use `export ADMIN_TOKEN=$(node -e "console.log(require('crypto').randomBytes(32).toString('hex'))")` and analogous variables. API binds loopback by default. Rotating tokens requires rerunning migrate with new random tokens. Docker credentials are demo-only.

## Verification

```powershell
npm run build
npm test
npm run benchmark
```

Tests and benchmarks spawn a disposable embedded PostgreSQL 19 beta process by default on supported x64 systems. On Windows, use a separate native PostgreSQL test database and set `$env:TEST_DATABASE_URL = "postgres://postgres:password@127.0.0.1:5432/dispatch_test"` if embedded startup fails. **Never use a real application database for TEST_DATABASE_URL: tests truncate the scheduler tables.** CI uses an isolated native PostgreSQL cluster on Windows. Docker Compose uses PostgreSQL 16; Docker itself is not needed for test runs.

## Engineering

- FIFO (earliest available time, then creation/time/id) or strict non-preemptive priority with deterministic ties; configure all worker processes consistently.
- Row-locking CTE with SKIP LOCKED; short transactions; fresh fencing token and durable attempt history on each claim.
- Scheduled jobs, fixed-rate recurring schedules with coalescing of missed ticks, unique occurrence keys, exponential retry and failed-job manual retry.
- Lease renewals, worker heartbeats, deadline recovery, cancellation and graceful drain. Result and attempt outcome committed together.
- Predefined echo, SHA-256 digest, asynchronous delay and deliberate failure handlers; no arbitrary code, filesystem execution or outbound task requests.
- Bearer tokens (hashed at rest, random provisioned tokens), owner scope and admin role, bounded request validation and structured logs. JSON operational counts and worker listing.
- Real PostgreSQL isolation, concurrency and HTTP tests; raw synthetic benchmark and EXPLAIN ANALYZE JSON in [results/benchmark.json](results/benchmark.json).

See [design](docs/DESIGN.md), [API reference](docs/API.md) and [experiments](docs/EXPERIMENTS.md).

This is a local prototype, not a production SLA. Strict priority can starve low-priority jobs under sustained load; scheduling is best-effort, not real-time. At-least-once attempts with bounded retries, not exactly-once external execution. No TLS termination, distributed rate limiter, external effects, cron/calendar DST, multi-region DB, disaster recovery, production deploy or automated browser UI tests. No previous projects modified.
