# Reliable Job Runner design

## Problem

Applications push slow or unreliable work into the background: sending an email, generating a
report, calling a flaky API. That work must survive things going wrong:

- the task fails temporarily (a timeout, a rate limit) and should be retried, but not forever;
- the task fails permanently (bad input) and should stop retrying and record why;
- the worker crashes or freezes halfway through, and the job must not be lost;
- the client submits the same request twice (a double click, a retried HTTP call), and the work
  must not happen twice.

This project builds a single-machine job queue that handles each case explicitly, with tests
that simulate every one of them.

## Scope of the MVP

- Submit a job with a kind, a JSON payload, and an optional idempotency key; check its status.
- Store jobs in SQLite so they survive a restart.
- One worker claims a job with a time-limited **lease**, runs it, and records the result.
- Bounded retries with exponential backoff; jobs that run out of attempts are marked failed with
  their last error.
- A job whose lease expires (worker crashed or froze) is recovered and retried.
- A small HTTP API for submitting jobs and reading their status.
- A harmless demo job: summarizing a local CSV file.

Out of scope for the MVP: multiple machines, priorities, cancellation, scheduling at a set time,
and a dashboard. (Priorities, cancellation and scheduling came later: see below.)

## Delivery guarantee: at least once, not exactly once

Consider a worker that finishes a job and then crashes **before** it records the job as done. To
the system, that looks exactly like a worker that crashed before doing anything. The only safe
response is to run the job again, so some work can run twice. No queue can tell those two cases
apart without the job's cooperation, so "exactly once" can't be guaranteed in general.

This runner therefore promises **at-least-once execution**, and makes duplicates harmless in two
ways:

1. **Idempotency keys on submission.** Submitting with a key that already exists returns the
   existing job instead of creating a second one.
2. **Idempotent job handlers.** Each handler is written so running it twice has the same effect
   as running it once. The demo writes its output with an atomic rename, so a second run simply
   replaces the file with an identical one.

## Job lifecycle

```
 submit ──► queued ──── claim (when run_after ≤ now) ────► running ──── success ────► succeeded
              ▲                                              │
              │  retryable failure or lease expired,         │  permanent failure, or
              └───────── attempts left: wait (backoff) ──────┤  no attempts left
                                                             └──────────────────────► failed
```

`succeeded`, `failed` and `cancelled` are terminal: nothing moves a job out of them.

| State | Meaning |
|---|---|
| `queued` | Waiting to run, not before `run_after`. |
| `running` | Claimed by a worker that holds a lease until `lease_expires_at`. |
| `succeeded` | Finished; `result` holds the output. Terminal. |
| `failed` | Gave up; `last_error` says why. Terminal. |
| `cancelled` | Somebody called it off. Terminal. |

## Leases and fencing

A worker claims a job for a fixed time (its lease) and may extend it while working. If the
lease runs out, the job is considered abandoned and goes back to the queue.

That creates a danger: a worker that was only **slow**, not dead, may come back after its lease
expired and the job was handed to another worker. If the slow worker could still record "done",
it might overwrite the newer attempt's result.

So each claim gets a **fencing token**: the attempt number. Completing, failing, or extending a
job requires the token of the current attempt. A worker holding an old token is refused, so a
stale worker can never change a job it no longer owns.

## Retries and backoff

After a retryable failure on attempt *n*, the job waits before it can be claimed again. The wait
uses exponential backoff with "full jitter": a random delay between 0 and
`min(cap, base × 2^(n−1))`. Exponential growth stops a struggling dependency from being hammered,
and the randomness keeps many failed jobs from all retrying at the same moment.

The random source is passed in, so tests can make it deterministic.

## Time

Times are integers in milliseconds, and the current time is always passed in, never read inside
the logic. Tests can therefore jump a lease past its expiry instantly instead of sleeping, and
every transition is deterministic.

## Storage

Jobs live in one SQLite table, `jobs`, in WAL mode so status reads can continue while a worker
writes. Each lifecycle step loads the job, applies the pure function from `jobs.py`, and writes
the result back, all inside one `BEGIN IMMEDIATE` transaction:

- **IMMEDIATE takes the write lock before reading.** Two workers can't both read "job 7 is
  queued" and both claim it: the second waits for the lock, then sees job 7 already running.
  Writers wait up to 5 seconds for the lock instead of failing at once.
- **Every UPDATE repeats what it read** (`WHERE job_id = ? AND state = ? AND attempts = ?`) and
  requires exactly one changed row. That's a backstop: if anything ever bypassed the lock, the
  write fails loudly instead of overwriting another worker's attempt.
- **The schema enforces the invariants** with CHECK constraints (only running jobs hold a lease,
  a queued job has an attempt left, a failed job has an error, payloads and results are valid
  JSON), so even a row written by another tool can't describe an impossible job.
- **Partial indexes** cover only queued jobs (for finding the next runnable one) and only
  running jobs (for finding expired leases), so those queries stay fast as finished jobs pile up.

The oldest runnable job is claimed first, after priorities (`ORDER BY run_after - priority * 60000,
job_id`).

## Scheduling, priorities, and cancelling

**Scheduling** reuses `run_after`, which already held a retry back until its backoff was over. A time in
the past counts as now, so a job can't claim to have waited for years and jump the queue.

**Priorities** are a head start, not a separate queue. Three designs were considered:

| Design | Problem |
|---|---|
| Strict order (highest priority first) | A steady stream of urgent jobs starves the rest forever |
| Priority that grows while a job waits | The order changes with time, so it can't be indexed, and every claim sorts the queue |
| Each point counts as a fixed extra wait | None of these: the order is fixed when the job is queued, and the wait is bounded |

The third is the same as the second when every job ages at the same rate, but needs only one number.
A test runs a full queue for ten simulated minutes and checks that the ordinary job runs exactly when
its head start is used up; another checks that SQLite's query plan has no sorting step.

A scheduled job that isn't due yet stays in the same index, so a claim may step over some of them.

**Cancelling** a queued job ends it. For a running job it sets `cancel_requested`:

| What happens next | The job ends as |
|---|---|
| The handler calls `ctx.heartbeat()`, which raises `Cancelled` | `cancelled` |
| The attempt fails and would have been retried | `cancelled` |
| The worker dies and its lease expires, with attempts left | `cancelled` |
| The attempt fails for good (permanent, or the last attempt) | `failed` |
| The handler finishes without noticing | `succeeded` |

Only the worker that holds the current token can report that it stopped, like every other outcome.

**Files from version 1** need a column and a state that their CHECK constraints don't allow. SQLite
can't change a constraint in place, so `jobrunner upgrade` copies the rows into a new table inside one
transaction. It is a command, not something `open` does on its own, because an older worker may still
be running on the file. Tests check that every row survives, that the result has the same schema as a
new file, and that a failed upgrade leaves the file byte for byte as it was.

### Idempotent submission

`idempotency_key` is a UNIQUE column. Submitting with a key that exists returns the existing job
(in whatever state it's now in) instead of creating a second one, so a client can safely retry a
submission whose response it never received. Reusing a key for a **different** kind or payload
is an error rather than a silent return of the old job, because that almost always means a client
bug. Payloads are stored as JSON with sorted keys, so `{"a": 1, "b": 2}` and `{"b": 2, "a": 1}`
count as the same request.

## The worker loop

Each turn of `Worker.run()`:

1. Return every job whose lease has expired to the queue (or fail it if no attempts are left).
2. Claim the oldest runnable job of a kind this worker has a handler for.
3. Run the handler: `handler(payload, ctx) -> result`.
4. Record the outcome: success with its result, a retry after backoff, or a final failure.
5. If nothing was runnable, sleep for the poll interval.

Handlers decide what a failure means by what they raise:

| Raised | Meaning | What happens |
|---|---|---|
| `Retryable` | Temporary (timeout, rate limit) | Retried after backoff, up to `max_attempts` |
| `Permanent` | Can never succeed (bad input, missing file) | Failed now, with the message |
| anything else | Unexpected | Retried (many unexpected errors are transient), but bounded, so a bug stops after `max_attempts` with `ErrorType: message` recorded |

A handler that runs long calls `ctx.heartbeat()` to extend its lease. If a handler finishes
**after** its lease expired, its result is discarded: another worker may already be running the
job again, so recording the late result could overwrite a newer attempt. The job runs again. That
is the at-least-once case, and a test shows the handler really running twice.

`KeyboardInterrupt` and `SystemExit` are not caught. If the process is killed mid-job, the job
stays `running`, nobody records anything, and lease expiry later returns it to the queue. A
recovered job waits out its backoff counted from the moment of recovery.

`stop()` lets the current job finish, then ends the loop, so stopping a worker doesn't abandon
work halfway. The clock and the sleep function are injected, so tests simulate minutes of
retries and lease expiries instantly.

### Demo job: `summarize_csv`

Reads a CSV and writes a JSON summary (row count, columns, and exact min/max/sum of numeric
columns, computed with `Decimal`). It is idempotent: the output is deterministic and written
with an atomic rename, so running it twice produces an identical file. Bad input (missing file,
not UTF-8, malformed CSV, missing output folder, output path equal to the input) is
`Permanent`, so it isn't retried pointlessly.

## HTTP API and command line

| Request | Responses |
|---|---|
| `POST /jobs` `{"kind", "payload", "max_attempts"}`, optional `Idempotency-Key` header | `201` created, with `Location`; `200` with `Idempotent-Replayed: true` when the same key and request were seen before; `409` when the key was used for a different request; `413` body over 64 KiB; `411` no Content-Length; `422` invalid body or unknown kind |
| `GET /jobs/{id}` | the job, or `404` |
| `POST /jobs/{id}/cancel` | `200` cancelled; `202` its worker was asked to stop; `409` already finished; `404` |
| `GET /jobs?state=&limit=` | recent jobs, optionally by state |
| `GET /stats` | how many jobs are in each state |

Unknown kinds are refused at submission: a misspelled kind would otherwise wait in the queue
forever, because no worker has a handler for it. Request bodies are strict (unknown fields are
errors). Like SplitLedger's web app, the API listens only on 127.0.0.1, rejects Host headers
other than localhost (DNS rebinding), refuses cross-site requests (CSRF), and grants no CORS.

Commands: `jobrunner init`, `submit` (with `--key`), `status`, `worker`, and `serve`. The worker
handles Ctrl+C and SIGTERM by finishing the current job, recording it, and exiting without
starting another. A second signal exits at once, and the job is then recovered by lease expiry.

The queue and worker use only the standard library; FastAPI and uvicorn are an optional `[api]`
extra, pinned to releases at least two weeks old.

## Failure demonstrations and measurements

`python examples/failure_demos.py` breaks the runner on purpose, with real processes and real
time, and prints what happens. `tests/test_demos.py` runs the same scenarios and checks their
outcomes, so these claims stay true.

| Scenario | What it shows |
|---|---|
| `kill -9` a worker mid-job | The job stays `running` with no one recording anything. Another worker recovers it within one lease of the kill (the lease runs from the last heartbeat), reruns it, and it succeeds on attempt 2. |
| A worker freezes past its lease | Another worker recovers the job and starts attempt 2. When the frozen worker wakes up and reports, it's refused with "stale token 1 for job 1: attempt 2 owns it now". |
| A flaky job, and one that always fails | The first succeeds on attempt 3; the second stops after 3 attempts with its last error. Gaps between attempts stay under the backoff ceilings, plus up to one poll interval. |
| The same POST sent twice, then the key reused | `201`, then `200` with `Idempotent-Replayed: true` for the same job, then `409`. One job exists. |
| A 30-second job cancelled from another process | It stops within a heartbeat (1 s), and the same worker runs the next job. |
| Throughput with 1, 2, and 4 workers | See below. |

**What throughput shows.** Each job is two write transactions (claim and complete), and SQLite
allows one writer at a time. For jobs that do almost nothing, the queue's own writes are the
whole cost, so extra workers only wait on the lock and throughput falls. For jobs that spend
time waiting, as most background work does (network calls, external APIs), workers overlap and
throughput scales close to linearly. Three runs on Claude's 2-CPU Linux workspace (Python 3.13,
SQLite 3.45), including worker startup:

| Workload | 1 worker | 2 workers | 4 workers |
|---|---:|---:|---:|
| 400 no-op jobs | 833–914 jobs/s | 530–797 jobs/s | 437–803 jobs/s |
| 120 jobs that wait 50 ms | 19 jobs/s | 37 jobs/s | 69–71 jobs/s |

No-op results vary a lot between runs, because the workers spend their time contending for one
lock; the waiting-job results are steady. The shape (no gain from more workers for no-op jobs, close
to linear for waiting jobs) is what the tests check.

## Invariants (what the tests must prove)

- A job only moves along the arrows in the lifecycle above; anything else is rejected.
- `succeeded`, `failed` and `cancelled` never change again.
- Once a cancel is accepted, the job never goes back to the queue.
- `attempts` never exceeds `max_attempts`, and every claim increases it by exactly one.
- A `queued` job always has an attempt left. Otherwise it could never run and never fail:
  it would wait forever. (Found when a deliberately broken retry limit got past the first
  version of these invariants.)
- A `running` job always has a lease owner and an expiry; no other state has either.
- A request with a stale fencing token never changes a job.
- A `succeeded` job has a result; a `failed` job has an error.
- Backoff delays are always between 0 and the cap.
- When workers in separate processes race for the same jobs, each job is claimed exactly once.

## Milestones

1. Design and the job state machine as pure functions, with stateful property tests.
2. SQLite storage with safe claiming: only one worker can claim a job.
3. Worker loop: run handlers, record results, retry with backoff, recover expired leases.
4. Idempotent submission and an HTTP API.
5. Crash and failure demonstrations, measured behavior.
6. README, architecture notes, and limitations.

All six are complete; see `PROGRESS.md`.
