# Progress

## Completed

### Milestone 1: Design and the job state machine
- `docs/design.md`: problem, scope, why delivery is at least once (not exactly once), the job
  lifecycle, leases and fencing tokens, backoff, injected time, and the invariants.
- `jobs.py`: pure transitions `submit`, `claim`, `extend_lease`, `complete`, `fail`, and
  `expire_lease` on immutable `Job` values, plus `RetryPolicy.backoff` (exponential with full
  jitter and a cap). Time is integer milliseconds passed in; randomness is passed in.
- Fencing: completing, failing, or extending needs the current attempt number, and an expired
  lease can't be used even by its owner.
- Tests: example tests for each transition, and a Hypothesis stateful test where several
  workers claim, stall, retry, and report late with old tokens in random order. Every
  rejected request must leave the job unchanged.
- Measured what the stateful test reaches. Widening its time jumps raised runs with a stale
  token around from 23 to 154 and lease recoveries from 46 to 399.
- Mutation testing: 10 deliberate bugs all caught. Checking the stateful test alone exposed a
  missing invariant: a job could be requeued with no attempts left and wait forever. Added "a
  queued job always has an attempt left".

### Milestone 2: SQLite storage and safe claiming
- `JobStore.open(path, create=...)`: one `jobs` table in WAL mode with CHECK constraints that
  mirror the invariants, a UNIQUE idempotency key, and partial indexes for queued and running
  jobs.
- `submit` (idempotent by key; a reused key with a different request is refused), `claim_next`
  (oldest runnable first), `extend_lease`, `complete`, `fail`, `recover_expired`, `get`, `list`,
  `counts`. Each step is one `BEGIN IMMEDIATE` transaction around a pure transition, and every
  UPDATE checks that exactly one row matched what was read.
- Race test: 4 or 8 separate processes compete for 120 or 160 jobs; each job must be claimed
  exactly once, by several workers. The first version barely raced (one worker took 186 of 200
  jobs), so workers now signal "ready" before a shared start signal and do simulated work. The
  test passed 20 of 20 runs. With the locking removed, 10 jobs were claimed twice, and the test
  caught it in 5 of 5 runs.
- Mutation testing also showed two redundant settings: a busy-timeout pragma that repeated
  Python's default 5-second lock wait (now one named setting, proven necessary: with zero wait the
  race fails with "database is locked") and an early JSON check that the transaction already
  covered (removed).

### Milestone 3: The worker loop
- `Worker(store, handlers, ...)`: `run_once()` recovers expired leases, claims a job of a known
  kind, runs its handler, and records success, retry, or failure; `run()` loops with a poll
  sleep and stops cleanly via `stop()` after the current job.
- `Retryable` / `Permanent` exceptions; unexpected errors are retried but bounded.
  `ctx.heartbeat()` extends the lease. A result that arrives after the lease was lost is
  discarded (`lease_lost`). A killed process leaves the job running until its lease expires.
- Demo handler `summarize_csv`: exact Decimal statistics, atomic output, idempotent, bad input
  is permanent.
- Tests use a fake clock and sleep: retries after backoff, attempts running out, the handler
  really running twice after a lost lease, heartbeats keeping a long job alive, recovery after a
  crash, graceful stop.
- Mutation testing: 15 deliberate bugs caught. Two of them (busy loop when idle, stop ignored)
  made tests hang rather than fail, so loop tests now count turns and fail fast. A thread-based
  timeout was tried first and broke, because SQLite connections can't cross threads. Two tests
  first assumed backoff after recovery started at lease expiry; it starts at recovery, and the
  tests now say so.

### Milestone 4: HTTP API and command line
- `api.py`: `POST /jobs` (Idempotency-Key header; 201, 200 replay, 409, 411, 413, 422),
  `GET /jobs/{id}`, `GET /jobs`, `GET /stats`; unknown kinds refused; strict bodies; local-only
  protections. Checked against a real server with curl for every response code.
- `cli.py`: `jobrunner init / submit / status / worker / serve`. The worker stops cleanly on
  SIGINT and SIGTERM, tested by signalling a real worker process mid-job.
- New demo handler `sleep` (heartbeats every second), for demos and the signal test.
- 11 deliberate bugs caught (replay status, conflict status, unknown kinds, size limit, CSRF,
  Host check, extra fields, type coercion, signal handling, listen address).

### Milestone 5: Failure demonstrations and measurements
- `examples/failure_demos.py` (scenarios: kill, stale, retries, duplicate, throughput) runs real
  worker processes and a real API server; `tests/test_demos.py` checks each scenario's outcome.
- New demo handler `flaky` (fails retryably on the first N attempts); worker command gains
  `--base-delay-ms` and `--max-delay-ms`.
- Results: recovery within one lease of a `kill -9`; a stale worker refused while the new
  attempt runs; retries within their backoff ceilings; a duplicate POST gives one job (201,
  200 replay, 409). Throughput: no-op jobs get slower with more workers (one SQLite writer at a
  time); 50 ms jobs scale from 19 to 69 jobs/s with 4 workers.
- Fixed while building: the stale-worker demo first showed the less interesting case (job
  already finished); the retry timing first read the database and missed fast attempts (now it
  reads the worker's millisecond log); the API demo used a fixed port (now a free one).
- Mutation-checked: no fencing, no lease recovery, key reuse allowed, and no backoff each fail a
  demo test. Demo tests passed 5 of 5 runs, and 6 of 6 under load.
- **Open (resolved in milestone 6, see below):** two intermittent failures not reproduced. The duplicate-submission demo once got an
  empty error body (13 later runs fine; the demo now reports odd responses instead of
  crashing), and one test failed once under the CI profile, test unknown (about 30 targeted runs
  fine, including under CPU load). If either recurs in GitHub Actions, the log will name it.

### Milestone 6: README and final review
- README for a first-time reader: the problem, why at-least-once, a real CLI session, a real
  failure-demo run, architecture and lifecycle diagrams, design decisions, the API, security,
  testing, measured throughput (ranges across three runs), and limitations.
- A test replays the README's CLI session and compares output, and fails if the README goes stale.
- The design doc's throughput table now shows ranges across three runs instead of one run's
  numbers, since no-op results vary a lot between runs.
- Review fix: the CLI read the worker's private `_stop`; it now uses a public `stopping` property.
- **Bug found while verifying on a clean checkout:** an API test failed intermittently.
  - Root cause, from the server log: each request's connection was opened by a FastAPI generator
    dependency and closed in its cleanup step. FastAPI runs both in its thread pool and may use
    different threads, and SQLite raised `ProgrammingError: SQLite objects created in a thread can
    only be used in that same thread` on close, so the request failed with a 500.
  - The test client didn't reproduce it (600 requests, all fine); 8 concurrent clients against a
    real server did, in about one request in 20–40.
  - Fix: `open_store(request)` in a `with` block inside each endpoint, so open, use and close
    happen on one thread.
  - Regression test `tests/test_api_server.py` (real server, 8 clients × 160 requests, exact
    status counts): failed or hung 3 of 3 runs on the old code, passed 8 of 8 on the fixed code.
    The original reproduction script gave 80 of 80 correct after the fix.
  - This very likely explains milestone 5's two unexplained failures (the demo's empty error body
    came from the real API server). Not proven, since neither was captured with a log.
  - SplitLedger had the same pattern; confirmed and fixed there too.

**Project status: MVP complete.** Every invariant in the design is tested; real-process demos
show crash recovery, fencing, retries, and idempotent submission; CI, README, and limitations
are in place.

### Milestone 7: Scheduling, priorities, and cancelling (2026-12-31)
- `run_at` holds a new job back; `--at`, `--delay-ms` and `run_at_ms` set it.
- Priorities from −10 to 10, each point worth one minute of waiting. Bounded, so nothing starves, and
  indexable, so claiming doesn't sort.
- `cancel` ends a queued job and asks a running one's worker to stop at its next heartbeat. The
  stateful tests gained cancelling and stopping, and a rule: a cancelled job never starts again.
- File format 2, with `jobrunner upgrade` for older files. Also checked by hand on a file written by the
  real earlier version.
- Mutation testing by hand: 10 deliberate bugs, all caught.

## Commands verified

| Where | Python | Command | Result |
|---|---|---|---|
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest`, dev and ci profiles | 39 passed (milestone 1) |
| GitHub Actions | 3.11–3.14, macOS 3.13 | `tests` workflow on `8a79625` | was still running when checked |
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest`, dev and ci profiles | 77 passed (milestone 2) |
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest`, dev and ci profiles | 103 passed (milestone 3) |
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest -W error::DeprecationWarning`, dev and ci profiles | 140 passed (milestone 4) |
| Claude's Linux workspace | 3.13 | live `jobrunner serve` plus curl, every response code | as documented |
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest` | 145 passed (milestone 5) |
| Claude's Linux workspace | 3.13 | `python examples/failure_demos.py` | numbers in docs/design.md |
| Claude's Linux workspace | 3.11, 3.13, 3.14 | `python -m pytest`, dev and ci profiles | 147 passed (milestone 6) |

| Claude's Linux workspace | 3.13 | `python -m pytest` | 208 passed (milestone 7) |

## Next

- Optional: a PostgreSQL backend with `SKIP LOCKED` for several machines, or repeating schedules.

## Concepts to review
- At-least-once vs exactly-once delivery, and why idempotency matters.
- Leases, and fencing tokens against stale workers.
- Exponential backoff with full jitter.
- Injecting time and randomness to make tests deterministic.
- Stateful property-based testing (Hypothesis `RuleBasedStateMachine`).
- Why FastAPI dependency cleanup can run on another thread, and why a test client can hide
  concurrency bugs that a real server reveals.
- Race conditions: why read-then-write needs one transaction; `BEGIN IMMEDIATE`; WAL mode.
- Optimistic checks (`WHERE ... AND state = ?`) as a backstop.
- Idempotency keys, and why reusing one for a different request is an error.
- Testing concurrency honestly: making sure the race actually happens.
- Retryable vs permanent failures, and why unexpected errors are retried but bounded.
- Heartbeats; why a late result must be discarded.
- Graceful shutdown; dependency injection of clock and sleep.
- HTTP status codes for idempotency (201, 200 replay, 409); why unknown kinds are rejected.
- Unix signals (SIGINT, SIGTERM) and clean shutdown.
- Why SQLite's single writer limits no-op throughput, and why waiting jobs still scale.
- Measuring honestly: state the machine, include what the number covers, check the shape in tests.
