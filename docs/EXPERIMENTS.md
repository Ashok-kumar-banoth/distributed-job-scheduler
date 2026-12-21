# Reproducible experiments

Run npm run benchmark against a disposable database, not real data. The program asserts completion and one successful attempt per job for six 120-job workloads, and asserts lost → succeeded history for a process terminated with SIGKILL. It saves environment, raw latency distributions and both real query plans in results/benchmark.json. Timings are illustrative, not statistically powered or production SLA. The two 4-slot async worker identities share one Node process and pool for the policy experiments; a separate child process is used for the crash test. Neither timing includes HTTP, and no distributed network throughput is claimed. Polling makes elapsed throughput coarse. FIFO and priority use identical synthetic batches; order alternates across repeats. Scheduling latency includes preload, so dispatch latency from worker launch is the clearer priority comparison. Execution latency measures durable attempt start to durable end; includes DB overhead. The indexed plan is the planner's default; forced sequential disables index and bitmap paths and is illustrative. Cache/order effects and selectivity prevent general claims. Low priority may suffer starvation under sustained high-priority arrival; finite workload demonstrates relative delay, not starvation freedom.

## Local run

v24.24.0, PostgreSQL 19.0 on x86_64-pc-linux-gnu, compiled by gcc (Ubuntu 7.5.0-3ubuntu1~18.04) 7.5.0, 64-bit, AMD EPYC 9V74 80-Core Processor.

| Policy | Median throughput (jobs/s) | Median repeat p95 scheduling ms | p95 execution ms | p95 high dispatch ms | p95 low dispatch ms |
|---|---:|---:|---:|---:|---:|
| fifo | 554.88 | 199.02 | 14.74 | 203.72 | 140.54 |
| priority | 595.93 | 213.91 | 12.79 | 42.56 | 182.22 |

Crash: 521.92 ms from observed child exit to second claim; 1723.57 ms to success; lease 500 ms, 10 ms backoff, 1200 ms delay. Outcomes ['lost', 'succeeded'].

- indexed: 1.495 ms; Limit / Index Only Scan.
- sequential: 1.231 ms; Limit / Sort.

23 tests and production build passed locally. Idle connection shutdown messages during temporary database teardown are handled and not failed assertions.
