"""Command line.

    jobrunner init jobs.db
    jobrunner submit jobs.db summarize_csv '{"input": "data.csv", "output": "summary.json"}' [--key K]
    jobrunner status jobs.db [JOB_ID]
    jobrunner worker jobs.db [--id worker-1] [--lease-ms 30000] [--max-jobs N]
    jobrunner serve jobs.db [--port 8000]

`worker` stops cleanly on Ctrl+C or SIGTERM: it finishes the job it's running,
records the result, and exits. A second Ctrl+C exits immediately; the job then
stays "running" until its lease expires and another worker recovers it.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from collections.abc import Sequence

from jobrunner.handlers import HANDLERS
from jobrunner.jobs import RetryPolicy
from jobrunner.store import IdempotencyConflict, JobNotFound, JobStore, StoreError
from jobrunner.worker import Worker, system_clock_ms

LOOPBACK = ("127.0.0.1", "localhost")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="jobrunner", description="A background job queue with retries.")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    init = commands.add_parser("init", help="create a new job file")
    init.add_argument("path")

    submit = commands.add_parser("submit", help="add a job")
    submit.add_argument("path")
    submit.add_argument("kind", choices=sorted(HANDLERS))
    submit.add_argument("payload", help="the job's input, as JSON")
    submit.add_argument("--key", help="idempotency key: submitting again with the same key won't add a second job")
    submit.add_argument("--max-attempts", type=int, default=RetryPolicy().max_attempts)

    status = commands.add_parser("status", help="show counts, or one job")
    status.add_argument("path")
    status.add_argument("job_id", nargs="?", type=int)

    worker = commands.add_parser("worker", help="run jobs until stopped")
    worker.add_argument("path")
    worker.add_argument("--id", default="worker-1", help="this worker's name (default worker-1)")
    worker.add_argument("--lease-ms", type=int, default=30_000)
    worker.add_argument("--poll-ms", type=int, default=1_000)
    worker.add_argument("--max-jobs", type=int, help="stop after this many jobs")
    worker.add_argument("--base-delay-ms", type=int, default=RetryPolicy().base_delay_ms,
                        help="first retry waits up to this long; doubles each attempt")
    worker.add_argument("--max-delay-ms", type=int, default=RetryPolicy().max_delay_ms,
                        help="longest wait between retries")

    serve = commands.add_parser("serve", help="run the HTTP API")
    serve.add_argument("path")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--host", default="127.0.0.1", choices=LOOPBACK,
                       help="only this computer can connect; the API has no logins")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "init":
            JobStore.open(args.path, create=True).close()
            print(f"created {args.path}")
        elif args.command == "submit":
            return _submit(args)
        elif args.command == "status":
            return _status(args)
        elif args.command == "worker":
            return _worker(args)
        else:
            return _serve(args)
    except (StoreError, OSError) as exc:
        print(f"jobrunner: error: {exc}", file=sys.stderr)
        return 1
    return 0


def _submit(args: argparse.Namespace) -> int:
    try:
        payload = json.loads(args.payload)
    except json.JSONDecodeError as exc:
        print(f"jobrunner: error: payload is not valid JSON: {exc}", file=sys.stderr)
        return 2
    with JobStore.open(args.path) as store:
        try:
            job, created = store.submit(args.kind, payload, system_clock_ms(),
                                        policy=RetryPolicy(max_attempts=args.max_attempts),
                                        idempotency_key=args.key)
        except (IdempotencyConflict, ValueError) as exc:
            print(f"jobrunner: error: {exc}", file=sys.stderr)
            return 2
    print(f"{'submitted' if created else 'already submitted'} job {job.job_id} ({job.state.value})")
    return 0


def _status(args: argparse.Namespace) -> int:
    with JobStore.open(args.path) as store:
        if args.job_id is None:
            print("  ".join(f"{state}: {n}" for state, n in store.counts().items()))
            return 0
        try:
            job = store.get(args.job_id)
        except JobNotFound as exc:
            print(f"jobrunner: error: {exc.args[0]}", file=sys.stderr)
            return 1
    print(f"job {job.job_id} ({job.kind}): {job.state.value}, attempt {job.attempts} of {job.max_attempts}")
    if job.result is not None:
        print(f"result: {json.dumps(job.result)}")
    if job.last_error:
        print(f"last error: {job.last_error}")
    return 0


def _worker(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    with JobStore.open(args.path) as store:
        try:
            policy = RetryPolicy(base_delay_ms=args.base_delay_ms, max_delay_ms=args.max_delay_ms)
        except ValueError as exc:
            print(f"jobrunner: error: {exc}", file=sys.stderr)
            return 2
        worker = Worker(store, HANDLERS, worker_id=args.id, lease_ms=args.lease_ms,
                        poll_interval_ms=args.poll_ms, policy=policy)

        def request_stop(signum, frame):
            if worker._stop.is_set():
                raise KeyboardInterrupt  # second signal: stop now
            logging.info("received %s; finishing the current job, then stopping", signal.Signals(signum).name)
            worker.stop()

        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
        print(f"worker {args.id} running; Ctrl+C to stop", file=sys.stderr, flush=True)
        worker.run(max_jobs=args.max_jobs)  # logs "stopped after N jobs" itself
    return 0


def _serve(args: argparse.Namespace) -> int:
    try:
        import uvicorn

        from jobrunner.api import create_app
    except ModuleNotFoundError as exc:
        print(f"jobrunner: error: the API needs extra packages ({exc.name}); "
              'install them with: python -m pip install -e ".[api]"', file=sys.stderr)
        return 1
    app = create_app(args.path)
    print(f"API for {args.path}: http://{args.host}:{args.port} (docs at /docs; Ctrl+C to stop)")
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
