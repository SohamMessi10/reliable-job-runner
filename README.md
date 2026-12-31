# Reliable Job Runner

[![tests](https://github.com/SohamMessi10/reliable-job-runner/actions/workflows/tests.yml/badge.svg)](https://github.com/SohamMessi10/reliable-job-runner/actions/workflows/tests.yml)

A background job queue that retries temporary failures, gives up on permanent ones, recovers
jobs from crashed workers, and never lets a stale worker overwrite a newer attempt. It runs on
one machine, stores jobs in SQLite, supports priorities, scheduled jobs and cancelling, and comes with a worker, an HTTP API, a command line, and a
script that breaks it on purpose to show it recovering.

## The problem

Applications push slow or unreliable work into the background: sending an email, generating a
report, calling a flaky API. Most of the difficulty lies in what happens when things go wrong:

- A task fails **temporarily** (a timeout, a rate limit). It should be retried, but not forever,
  and not all at the same moment as every other failed task.
- A task fails **permanently** (bad input). Retrying wastes time; it should stop and say why.
- A worker **crashes or freezes** halfway through. The job must not be lost, and when the frozen
  worker wakes up it must not overwrite the work of whoever took over.
- A client **submits twice** (a double click, an HTTP retry after a timeout). The work must not
  be created twice.

Each of these has explicit handling here, and the tests and demos show it working.

## Why "at least once", not "exactly once"

Suppose a worker finishes a job and then crashes **before** recording that it's done. To the
queue, that looks identical to a worker that crashed before starting. The only safe choice is to
run the job again, so some work can run twice. No queue can tell those two cases apart without
the job's help, so exactly-once execution can't be guaranteed in general.

This runner guarantees **at-least-once** execution and makes duplicates harmless:

1. **Idempotency keys** on submission: the same request with the same key returns the existing
   job instead of creating a second one.
2. **Idempotent handlers**: the demo job writes its output with an atomic rename, so running it
   twice produces an identical file.

## Quick start

```bash
git clone https://github.com/SohamMessi10/reliable-job-runner.git
cd reliable-job-runner
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
python -m pytest
```

Requires Python 3.11 or newer. CI runs the tests on Python 3.11–3.14 on Linux and 3.13 on macOS.
The queue and worker use only the standard library; the HTTP API is an optional extra
(`pip install -e ".[api]"`).

A real session, with a CSV summary job and a job whose input is missing:

```console
$ jobrunner init jobs.db
created jobs.db
$ jobrunner submit jobs.db summarize_csv '{"input": "sales.csv", "output": "summary.json"}' --key report-oct
submitted job 1 (queued)
$ jobrunner submit jobs.db summarize_csv '{"input": "sales.csv", "output": "summary.json"}' --key report-oct
already submitted job 1 (queued)
$ jobrunner submit jobs.db summarize_csv '{"input": "missing.csv", "output": "x.json"}'
submitted job 2 (queued)
$ jobrunner worker jobs.db --max-jobs 2
worker worker-1 running; Ctrl+C to stop
INFO worker worker-1 started; handles flaky, sleep, summarize_csv
INFO job 1 (summarize_csv) attempt 1/5 started
INFO job 1 succeeded
INFO job 2 (summarize_csv) attempt 1/5 started
WARNING job 2 attempt 1 failed (failed): input file missing.csv does not exist
INFO worker worker-1 stopped after 2 jobs
$ jobrunner status jobs.db
queued: 0  running: 0  succeeded: 1  failed: 1  cancelled: 0
$ jobrunner status jobs.db 1
job 1 (summarize_csv): succeeded, attempt 1 of 5
result: {"columns": ["id", "city", "amount"], "numeric": {"amount": {"max": "19.99", "min": "-2.00", "sum": "23.00"}, "id": {"max": "3", "min": "1", "sum": "6"}}, "rows": 3}
```

The second submission with the same key didn't create a job. The missing file is a permanent
error, so it failed after one attempt instead of being retried five times. (Log timestamps
removed for width.)

Jobs can also wait for a time, go ahead of others, or be called off:

```bash
jobrunner submit jobs.db sleep '{"seconds": 60}' --at 2027-01-31T09:00
jobrunner submit jobs.db sleep '{"seconds": 60}' --delay-ms 5000 --priority 5
jobrunner cancel jobs.db 3
```

A job file made by version 1 of the format needs `jobrunner upgrade jobs.db` once. Stop its workers
first.

## Watching it recover

`python examples/failure_demos.py` runs real worker processes and a real API server, and breaks
them on purpose. This is an actual run:

```
1. Worker killed mid-job (kill -9, lease 2000 ms)
   worker-a killed; job is still marked running by worker-a
   recovered 1814 ms after the kill: a lease runs from the last heartbeat, so recovery comes within one lease (2000 ms) of the kill
   worker-b restarted it 1931 ms after the kill and finished at 4934 ms, on attempt 2

2. Stale worker (freezes for longer than its 500 ms lease)
   slow-worker claimed job 1 (attempt 1) and froze
   fast-worker recovered it and started attempt 2
   slow-worker woke up and tried to record its result: refused (stale token 1 for job 1: attempt 2 owns it now)
   fast-worker finished; final result: {'by': 'fast-worker'}

3. Retries (backoff ceiling 400 ms, doubling, with random jitter below it)
   job 1 (fails twice): succeeded after 3 attempts; gaps between attempts [290, 164] ms (backoff ceilings [400, 800] ms, plus up to one 20 ms poll and the attempt itself)
      result: {'succeeded_on_attempt': 3}
   job 2 (never succeeds): failed after 3 attempts; gaps between attempts [164, 103] ms (backoff ceilings [400, 800] ms, plus up to one 20 ms poll and the attempt itself)
      last error: simulated outage on attempt 3

4. Duplicate submission through the real HTTP API
   first POST: 201 (job 1); retried POST: 200, Idempotent-Replayed: true (job 1)
   same key, different job: 409 (idempotency key 'checkout-41' was already used for job 1 with a different kind or payload)
   jobs in the database: 1

5. Cancelling a 30 s job while it runs
   asked worker to stop job 1; it stops at its next heartbeat
   job 1 cancelled 607 ms later (it sends a heartbeat every second); the same worker then ran job 2: succeeded
```

`tests/test_demos.py` runs the same scenarios and checks these outcomes, so the demo can't
quietly stop being true.

## How it works

```
 client ──► HTTP API (api.py) or CLI (cli.py)
                │  submit / status
                ▼
            JobStore (store.py) ── SQLite file: one `jobs` table, WAL mode
                ▲      every change = BEGIN IMMEDIATE + a pure transition from jobs.py
                │  claim / heartbeat / complete / fail / recover
            Worker (worker.py) ──► handler(payload, ctx) in handlers.py
```

### Job lifecycle

```
 submit ──► queued ──── claim (when run_after ≤ now) ────► running ──── success ────► succeeded
              ▲                                              │
              │  retryable failure or lease expired,         │  permanent failure, or
              └───────── attempts left: wait (backoff) ──────┤  no attempts left
                                                             └──────────────────────► failed

 cancel:  queued ──► cancelled
          running ──► asked to stop ──► cancelled   (or succeeded, if it finishes first)
```

Every transition is a pure function in `jobs.py`. Each one takes a job and the current time and
returns a new job, and nothing reads the clock, so tests can jump past a lease expiry instantly.

## Design decisions

**Leases, so crashed workers don't lose jobs.** A worker holds a job only until its lease
expires, and long jobs extend it with `ctx.heartbeat()`. If the worker dies, any worker returns
the job to the queue once the lease runs out.

**Fencing tokens, so stale workers can't overwrite newer attempts.** Each claim increments the
job's attempt number, and that number is the token. Completing, failing, or extending a job needs
the current token. A worker that froze past its lease and wakes up still holds the old number,
so its late result is refused, as demo 2 shows.

**Race-safe claiming.** Each change happens in one `BEGIN IMMEDIATE` transaction, which takes
SQLite's write lock before reading. Two workers can't both read "job 7 is queued" and both claim
it. As a second safeguard, every update repeats what it read (`WHERE state = ? AND attempts = ?`)
and requires exactly one changed row. A test runs 4 or 8 separate processes against the same
jobs and checks that each job is claimed exactly once.

**Handlers decide what a failure means.** `Retryable` means try again with backoff; `Permanent`
means stop now. Any other exception is retried but bounded by `max_attempts`, so a bug stops after
a few tries with `ErrorType: message` recorded.

**Exponential backoff with full jitter.** After attempt *n* fails, the job waits a random time
between 0 and `min(cap, base × 2^(n−1))`. The waits grow so a struggling service isn't hammered,
and the randomness keeps many failed jobs from retrying at the same instant.

**Priorities that can't starve anyone.** Strict priorities let a steady stream of urgent jobs block
an ordinary one forever. Here each priority point (−10 to 10) counts as one extra minute of waiting.
An urgent job still goes first, but a job that is ten points lower can be overtaken only by jobs that
arrive in the next ten minutes. A job's place then depends on one number that never changes while it
waits, so SQLite reads jobs in order from an index.

**Cancelling a running job is a request.** Its handler is code in another process, and stopping it
by force could leave work half done. So cancelling sets a flag, and the worker hears of it at the
next `ctx.heartbeat()`, which raises `Cancelled`. The handler can clean up first. If the attempt fails
or its worker dies, the cancel takes the place of the retry. If the handler finishes before it notices,
the job succeeded, because the work was done.

**Rules live in the database too.** The SQLite schema's CHECK constraints mirror the lifecycle's
rules: only a running job holds a lease, a queued job always has an attempt left, and a failed job
records an error. Even a row written by another tool can't describe an impossible job.

**Clean shutdown.** Ctrl+C or SIGTERM makes the worker finish and record the current job, then
exit without starting another. A second signal exits at once; the job is then recovered by lease
expiry.

## HTTP API

`jobrunner serve jobs.db` starts it on http://127.0.0.1:8000, with interactive docs at `/docs`.

| Request | Responses |
|---|---|
| `POST /jobs` `{"kind", "payload", "max_attempts", "run_at_ms", "priority"}`, optional `Idempotency-Key` header | `201` created; `200` with `Idempotent-Replayed: true` for a repeat of an earlier request; `409` key reused for a different request; `413` body over 64 KiB; `422` invalid body or unknown kind |
| `GET /jobs/{id}` | the job, or `404` |
| `POST /jobs/{id}/cancel` | `200` cancelled; `202` its worker was asked to stop; `409` already finished; `404` |
| `GET /jobs?state=&limit=` | recent jobs, optionally filtered by state |
| `GET /stats` | how many jobs are in each state |

Unknown kinds are refused at submission. A misspelled kind would otherwise wait in the queue
forever, because no worker has a handler for it.

## Security

The API has no accounts, so it is built for one computer, not the internet:

- It listens only on 127.0.0.1; `--host` accepts nothing else.
- It rejects Host headers other than localhost, which blocks DNS rebinding (a malicious site
  pointing its own domain at 127.0.0.1).
- It refuses state-changing requests a browser sends from another site (CSRF), and grants no CORS.
- Request bodies are strict (unknown fields are errors) and capped at 64 KiB.
- Payloads and results must be valid JSON; NaN and Infinity are rejected.

## Testing

- **208 tests**, run in CI on Python 3.11–3.14 (Linux) and 3.13 (macOS).
- **Stateful property tests (Hypothesis):** three simulated workers claim, stall, fail, and report
  late with old tokens in random order, while somebody cancels the job, and every step must keep the lifecycle's rules.
- **Real concurrency:** separate processes race for the same jobs, and each must be claimed
  exactly once. The test also checks that several workers really competed, after the first
  version turned out to let one worker take 186 of 200 jobs.
- **Real failures:** a worker killed with `kill -9`, real SIGINT and SIGTERM sent to a worker
  mid-job, a real API server.
- **Mutation testing, by hand:** important rules were broken on purpose to confirm a test fails.
  This found a missing rule: a job could go back to the queue with no attempts left and then wait
  forever. That rule is now enforced both in the code and by the database.
- **A bug only a real server showed.** Each request's database connection used to be opened in a
  FastAPI dependency and closed in its cleanup step, which FastAPI may run on a different worker
  thread. SQLite refuses that, so about one request in 20–40 failed with a 500, or stalled.
  600 test-client requests never triggered it; 8 concurrent clients against a real server did.
  Endpoints now open and close their own connection, and that load test is in the suite
  (`tests/test_api_server.py`): it failed or hung 3 of 3 times before the fix and passes after.

### Throughput (measured)

Each job is two write transactions (claim and complete), and SQLite allows one writer at a time.
Three runs on a 2-CPU Linux workspace (Python 3.13, SQLite 3.45), including worker startup:

| Workload | 1 worker | 2 workers | 4 workers |
|---|---:|---:|---:|
| 400 no-op jobs | 833–914 jobs/s | 530–797 jobs/s | 437–803 jobs/s |
| 120 jobs that wait 50 ms | 19 jobs/s | 37 jobs/s | 69–71 jobs/s |

For jobs that do nothing, the queue's own writes are the whole cost. Extra workers only wait for
the lock, so throughput doesn't improve and varies between runs. For jobs that spend time
waiting, as most background work does (network calls, external services), workers overlap and
throughput scales almost linearly. Run `python examples/failure_demos.py throughput` to measure
your own machine.

## Limitations

- **One machine.** SQLite is a local file. Running workers on several machines would need a
  database server, such as PostgreSQL with `SELECT ... FOR UPDATE SKIP LOCKED`.
- **One writer at a time** limits throughput for very short jobs (see above).
- **Cancelling needs heartbeats.** A handler that never calls `ctx.heartbeat()` runs to the end.
- **No repeating schedules.** A job can wait for one time; there is no "every Monday".
- **At-least-once:** a handler can run more than once, so handlers with outside effects (sending
  an email, charging a card) must be idempotent themselves.
- **Heartbeats are manual.** A long handler must call `ctx.heartbeat()`; one that blocks longer
  than its lease without doing so will be run again.
- **No accounts on the API**, so it must not be exposed beyond the local machine.

More detail on every decision is in [`docs/design.md`](docs/design.md).

## License

[MIT](LICENSE)
