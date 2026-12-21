CREATE TABLE IF NOT EXISTS accounts (
 id uuid PRIMARY KEY, name text NOT NULL UNIQUE, role text NOT NULL CHECK(role IN ('operator','admin')),
 token_hash text NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS workers (
 id uuid PRIMARY KEY, label text NOT NULL, concurrency integer NOT NULL CHECK(concurrency BETWEEN 1 AND 64),
 heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(), stopped_at timestamptz
);
CREATE TABLE IF NOT EXISTS schedules (
 id uuid PRIMARY KEY, owner_id uuid NOT NULL REFERENCES accounts(id), task text NOT NULL CHECK(task IN ('echo','digest','delay','fail')),
 payload jsonb NOT NULL, priority integer NOT NULL CHECK(priority BETWEEN 0 AND 9),
 max_attempts integer NOT NULL CHECK(max_attempts BETWEEN 1 AND 10), timeout_ms integer NOT NULL CHECK(timeout_ms BETWEEN 100 AND 60000),
 backoff_ms integer NOT NULL CHECK(backoff_ms BETWEEN 10 AND 60000),
 interval_seconds integer NOT NULL CHECK(interval_seconds BETWEEN 1 AND 86400),
 next_at timestamptz NOT NULL, active boolean NOT NULL DEFAULT true,
 idem_key text NOT NULL, fingerprint text NOT NULL, UNIQUE(owner_id,idem_key)
);
CREATE TABLE IF NOT EXISTS jobs (
 id uuid PRIMARY KEY, owner_id uuid NOT NULL REFERENCES accounts(id), schedule_id uuid REFERENCES schedules(id),
 scheduled_tick timestamptz, task text NOT NULL CHECK(task IN ('echo','digest','delay','fail')), payload jsonb NOT NULL,
 priority integer NOT NULL CHECK(priority BETWEEN 0 AND 9), state text NOT NULL DEFAULT 'queued'
 CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), available_at timestamptz NOT NULL,
 max_attempts integer NOT NULL CHECK(max_attempts BETWEEN 1 AND 10),
 timeout_ms integer NOT NULL CHECK(timeout_ms BETWEEN 100 AND 60000), backoff_ms integer NOT NULL CHECK(backoff_ms BETWEEN 10 AND 60000),
 cycle_attempts integer NOT NULL DEFAULT 0 CHECK(cycle_attempts >= 0), attempt_seq integer NOT NULL DEFAULT 0 CHECK(attempt_seq >= cycle_attempts),
 worker_id uuid REFERENCES workers(id), lease_token uuid, lease_until timestamptz, deadline_at timestamptz,
 finished_at timestamptz, result jsonb, last_error text, idem_key text, fingerprint text,
 UNIQUE(owner_id,idem_key), UNIQUE(schedule_id,scheduled_tick),
 CHECK ((schedule_id IS NULL) = (scheduled_tick IS NULL)),
 CHECK ((idem_key IS NULL) = (fingerprint IS NULL)),
 CHECK ((state='running' AND worker_id IS NOT NULL AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND deadline_at IS NOT NULL)
 OR (state<>'running' AND worker_id IS NULL AND lease_token IS NULL AND lease_until IS NULL AND deadline_at IS NULL)),
 CHECK ((state IN ('succeeded','failed','cancelled')) = (finished_at IS NOT NULL))
);
CREATE TABLE IF NOT EXISTS attempts (
 job_id uuid NOT NULL REFERENCES jobs(id), seq integer NOT NULL, worker_id uuid NOT NULL REFERENCES workers(id),
 token uuid NOT NULL UNIQUE, started_at timestamptz NOT NULL DEFAULT clock_timestamp(), ended_at timestamptz,
 outcome text NOT NULL DEFAULT 'running' CHECK(outcome IN ('running','succeeded','error','timeout','lost','cancelled')),
 error text, PRIMARY KEY(job_id,seq), CHECK ((outcome='running') = (ended_at IS NULL))
);
CREATE INDEX IF NOT EXISTS queue_priority ON jobs(priority DESC,available_at,created_at,id) WHERE state='queued';
CREATE INDEX IF NOT EXISTS queue_fifo ON jobs(available_at,created_at,id) WHERE state='queued';
CREATE INDEX IF NOT EXISTS running_lease ON jobs(lease_until) WHERE state='running';
CREATE INDEX IF NOT EXISTS running_deadline ON jobs(deadline_at) WHERE state='running';
CREATE INDEX IF NOT EXISTS owner_recent ON jobs(owner_id,created_at DESC,id);
CREATE INDEX IF NOT EXISTS schedule_due ON schedules(next_at) WHERE active;
