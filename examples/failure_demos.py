"""Break the job runner on purpose, with real processes and real time, and show what happens.

    python examples/failure_demos.py            # all scenarios, about 30 seconds
    python examples/failure_demos.py kill       # one scenario: kill, stale, retries, duplicate, cancel, throughput

Each scenario returns its measurements as a dict, which tests/test_demos.py checks, so
what the README says these demos show stays true.
"""

from __future__ import annotations

import os
import platform
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from jobrunner import JobStore, RetryPolicy, State, TransitionError
from jobrunner.worker import system_clock_ms

PY = sys.executable


def _say(text: str = "") -> None:
    print(text, flush=True)


def _start_worker(db: Path, worker_id: str, *extra: str) -> subprocess.Popen:
    return subprocess.Popen(
        [PY, "-m", "jobrunner.cli", "worker", str(db), "--id", worker_id, "--poll-ms", "20", *extra],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
    )


def _wait(predicate, timeout: float = 30.0, every: float = 0.01) -> float:
    """Wait until predicate() is true; return the moment it became true (time.monotonic())."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return time.monotonic()
        time.sleep(every)
    raise TimeoutError("condition never became true")


def _job(db: Path, job_id: int):
    with JobStore.open(db) as store:
        return store.get(job_id)


def _stop(*procs: subprocess.Popen) -> None:
    for proc in procs:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    for proc in procs:
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


# --- 1. a worker killed mid-job --------------------------------------------------


def kill_mid_job(workdir: Path, lease_ms: int = 2_000) -> dict:
    """kill -9 a worker while it runs a job; a second worker recovers and finishes it."""
    _say(f"1. Worker killed mid-job (kill -9, lease {lease_ms} ms)")
    db = workdir / "kill.db"
    with JobStore.open(db, create=True) as store:
        store.submit("sleep", {"seconds": 3}, now=system_clock_ms())

    a = _start_worker(db, "worker-a", "--lease-ms", str(lease_ms))
    _wait(lambda: _job(db, 1).state is State.RUNNING)
    time.sleep(1.2)  # partway through the job, after at least one heartbeat
    a.send_signal(signal.SIGKILL)  # can't be caught: no cleanup, nothing recorded
    killed_at = time.monotonic()
    a.wait()
    _say(f"   worker-a killed; job is still marked {_job(db, 1).state.value} by {_job(db, 1).lease_owner}")

    b = _start_worker(db, "worker-b", "--lease-ms", str(lease_ms), "--base-delay-ms", "200", "--max-delay-ms", "200")
    try:
        recovered_at = _wait(lambda: _job(db, 1).lease_owner == "worker-b" or _job(db, 1).state is State.QUEUED)
        picked_up_at = _wait(lambda: _job(db, 1).lease_owner == "worker-b")
        done_at = _wait(lambda: _job(db, 1).state is State.SUCCEEDED, timeout=30)
    finally:
        _stop(b)
    job = _job(db, 1)
    result = {
        "lease_ms": lease_ms,
        "recovered_after_ms": round((recovered_at - killed_at) * 1000),
        "restarted_after_ms": round((picked_up_at - killed_at) * 1000),
        "finished_after_ms": round((done_at - killed_at) * 1000),
        "attempts": job.attempts,
        "state": job.state.value,
    }
    _say(f"   recovered {result['recovered_after_ms']} ms after the kill: a lease runs from the last "
         f"heartbeat, so recovery comes within one lease ({lease_ms} ms) of the kill")
    _say(f"   "
         f"worker-b restarted it {result['restarted_after_ms']} ms after the kill and finished at "
         f"{result['finished_after_ms']} ms, on attempt {job.attempts}")
    return result


# --- 2. a stale worker comes back -----------------------------------------------


def stale_worker(workdir: Path, lease_ms: int = 500) -> dict:
    """A worker freezes past its lease; another takes over; the first one's late result is refused."""
    _say(f"2. Stale worker (freezes for longer than its {lease_ms} ms lease)")
    db = workdir / "stale.db"
    policy = RetryPolicy(base_delay_ms=1, max_delay_ms=1)
    with JobStore.open(db, create=True) as slow, JobStore.open(db) as fast:
        slow.submit("sleep", {"seconds": 0}, now=system_clock_ms(), policy=policy)
        mine = slow.claim_next("slow-worker", system_clock_ms(), lease_ms)
        _say(f"   slow-worker claimed job 1 (attempt {mine.token}) and froze")
        time.sleep(lease_ms / 1000 + 0.1)  # the freeze: a long GC pause, a laptop going to sleep
        fast.recover_expired(system_clock_ms(), policy)
        time.sleep(0.01)
        theirs = fast.claim_next("fast-worker", system_clock_ms(), lease_ms)
        _say(f"   fast-worker recovered it and started attempt {theirs.token}")
        # The slow worker wakes up while fast-worker is still running the job.
        try:
            slow.complete(mine.job_id, mine.token, system_clock_ms(), {"by": "slow-worker"})
            refused, reason = False, ""
        except TransitionError as exc:
            refused, reason = True, str(exc)
        _say(f"   slow-worker woke up and tried to record its result: {'refused' if refused else 'ACCEPTED'}"
             f" ({reason})")
        fast.complete(theirs.job_id, theirs.token, system_clock_ms(), {"by": "fast-worker"})
        final = slow.get(1)
    _say(f"   fast-worker finished; final result: {final.result}")
    return {"refused": refused, "reason": reason, "result": final.result, "attempts": final.attempts}


# --- 3. retries with real timing --------------------------------------------------


def retries(workdir: Path, base_delay_ms: int = 400, max_delay_ms: int = 5_000) -> dict:
    """A job that fails twice then succeeds, and one that never succeeds, with measured gaps."""
    _say(f"3. Retries (backoff ceiling {base_delay_ms} ms, doubling, with random jitter below it)")
    db = workdir / "retries.db"
    with JobStore.open(db, create=True) as store:
        store.submit("flaky", {"fail_attempts": 2}, now=system_clock_ms(), policy=RetryPolicy(max_attempts=5))
        store.submit("flaky", {"fail_attempts": 99}, now=system_clock_ms(), policy=RetryPolicy(max_attempts=3))

    worker = _start_worker(db, "worker", "--base-delay-ms", str(base_delay_ms), "--max-delay-ms", str(max_delay_ms))
    try:
        _wait(lambda: all(_job(db, j).state.terminal for j in (1, 2)), timeout=60)
    finally:
        _stop(worker)
    # The worker logs "job N (...) attempt K/M started" with a millisecond timestamp.
    import re
    from datetime import datetime

    seen: dict[int, list[float]] = {1: [], 2: []}
    for line in worker.stderr.read().splitlines():
        match = re.match(r"(\S+ \S+),(\d{3}) INFO job (\d+) \(flaky\) attempt (\d+)/\d+ started", line)
        if match:
            when = datetime.strptime(match[1], "%Y-%m-%d %H:%M:%S").timestamp() + int(match[2]) / 1000
            seen[int(match[3])].append(when)

    out = {}
    for job_id, label in ((1, "fails twice"), (2, "never succeeds")):
        job = _job(db, job_id)
        times = seen[job_id]
        gaps = [round((b - a) * 1000) for a, b in zip(times, times[1:])]
        ceilings = [min(max_delay_ms, base_delay_ms * 2 ** n) for n in range(len(gaps))]
        out[label] = {"state": job.state.value, "attempts": job.attempts, "gaps_ms": gaps,
                      "ceilings_ms": ceilings, "result": job.result, "last_error": job.last_error}
        _say(f"   job {job_id} ({label}): {job.state.value} after {job.attempts} attempts; "
             f"gaps between attempts {gaps} ms (backoff ceilings {ceilings} ms, plus up to one "
             f"20 ms poll and the attempt itself)")
        _say(f"      {('result: ' + str(job.result)) if job.result else ('last error: ' + str(job.last_error))}")
    return out


# --- 4. a duplicate submission through the HTTP API -------------------------------------


def _free_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))  # port 0: the system picks a free one
        return sock.getsockname()[1]


def duplicate_submission(workdir: Path, port: int | None = None) -> dict:
    """POST the same job twice with one Idempotency-Key, then reuse the key for a different job."""
    import json
    import urllib.error
    import urllib.request

    _say("4. Duplicate submission through the real HTTP API")
    port = port or _free_port()
    db = workdir / "api.db"
    JobStore.open(db, create=True).close()
    server = subprocess.Popen([PY, "-m", "jobrunner.cli", "serve", str(db), "--port", str(port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

    def post(body: dict, key: str):
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/jobs", data=json.dumps(body).encode(), method="POST",
            headers={"content-type": "application/json", "Idempotency-Key": key})
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, response.headers.get("Idempotent-Replayed"), json.load(response)
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                return exc.code, None, json.loads(raw)
            except json.JSONDecodeError:
                # Report what actually came back instead of crashing the demo.
                return exc.code, None, {"detail": f"non-JSON response: {raw[:200]!r}", "job_id": None}

    try:
        def up():
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/stats", timeout=1).close()
                return True
            except OSError:
                return False

        _wait(up, timeout=30, every=0.05)
        body = {"kind": "sleep", "payload": {"seconds": 0}}
        first = post(body, "checkout-41")
        second = post(body, "checkout-41")  # the client timed out and retried
        conflict = post({"kind": "sleep", "payload": {"seconds": 9}}, "checkout-41")
    finally:
        _stop(server)
    with JobStore.open(db) as store:
        jobs_created = sum(store.counts().values())
    _say(f"   first POST: {first[0]} (job {first[2]['job_id']}); retried POST: {second[0]}, "
         f"Idempotent-Replayed: {second[1]} (job {second[2]['job_id']})")
    _say(f"   same key, different job: {conflict[0]} ({conflict[2]['detail']})")
    _say(f"   jobs in the database: {jobs_created}")
    return {"statuses": [first[0], second[0], conflict[0]], "replayed": second[1],
            "same_job": first[2]["job_id"] == second[2]["job_id"], "jobs_created": jobs_created}


# --- 5. cancelling a job that is already running ---------------------------------------


def cancel_running(workdir: Path, seconds: int = 30) -> dict:
    """Cancel a long job from another process; its worker stops it and moves on to the next job."""
    _say(f"5. Cancelling a {seconds} s job while it runs")
    db = workdir / "cancel.db"
    with JobStore.open(db, create=True) as store:
        store.submit("sleep", {"seconds": seconds}, now=system_clock_ms())
        store.submit("sleep", {"seconds": 0}, now=system_clock_ms())
    worker = _start_worker(db, "worker")
    try:
        _wait(lambda: _job(db, 1).state is State.RUNNING)
        time.sleep(0.3)  # let it get going
        asked = subprocess.run([PY, "-m", "jobrunner.cli", "cancel", str(db), "1"],
                               capture_output=True, text=True, check=True)
        asked_at = time.monotonic()
        _say(f"   {asked.stdout.strip()}")
        stopped_at = _wait(lambda: _job(db, 1).state.terminal)
        _wait(lambda: _job(db, 2).state.terminal)
    finally:
        _stop(worker)
    job, following = _job(db, 1), _job(db, 2)
    result = {"state": job.state.value, "attempts": job.attempts, "next_job": following.state.value,
              "stopped_after_ms": round((stopped_at - asked_at) * 1000)}
    _say(f"   job 1 {result['state']} {result['stopped_after_ms']} ms later (it sends a heartbeat every second); "
         f"the same worker then ran job 2: {result['next_job']}")
    return result


# --- 6. throughput -------------------------------------------------------------------


def throughput(workdir: Path, worker_counts: tuple[int, ...] = (1, 2, 4),
               workloads: tuple[tuple[float, int], ...] = ((0.0, 400), (0.05, 120))) -> dict:
    """Jobs per second with 1, 2, and 4 worker processes, for no-op jobs and for 50 ms jobs.

    No-op jobs measure the queue's own overhead: each job is two write transactions, and
    SQLite allows one writer at a time, so more workers can't make that faster. Jobs that
    spend time waiting (like a network call) are where more workers help.
    """
    _say(f"6. Throughput on {os.cpu_count()} CPUs, {platform.system()} {platform.machine()}, "
         f"Python {platform.python_version()}, SQLite {sqlite3.sqlite_version}")
    results: dict[str, dict[int, int]] = {}
    for seconds, n_jobs in workloads:
        label = "no-op jobs" if seconds == 0 else f"{round(seconds * 1000)} ms jobs"
        results[label] = {}
        for count in worker_counts:
            db = workdir / f"bench-{seconds}-{count}.db"
            with JobStore.open(db, create=True) as store:
                for _ in range(n_jobs):
                    store.submit("sleep", {"seconds": seconds}, now=0)
            start = time.monotonic()
            workers = [_start_worker(db, f"w{i}") for i in range(count)]
            try:
                def drained():
                    with JobStore.open(db) as store:
                        return store.counts()["succeeded"] == n_jobs

                end = _wait(drained, timeout=300, every=0.02)
            finally:
                _stop(*workers)
            # Includes starting the worker processes, so this slightly understates steady-state speed.
            results[label][count] = round(n_jobs / (end - start))
        line = ", ".join(f"{c} worker{'s' if c > 1 else ''}: {r}/s" for c, r in results[label].items())
        _say(f"   {label} ({n_jobs} jobs): {line}")
    return {"jobs_per_second": results, "cpus": os.cpu_count(), "system": platform.system(),
            "machine": platform.machine(), "python": platform.python_version(), "sqlite": sqlite3.sqlite_version}


SCENARIOS = {"kill": kill_mid_job, "stale": stale_worker, "retries": retries,
             "duplicate": duplicate_submission, "cancel": cancel_running, "throughput": throughput}


def main(argv: list[str]) -> int:
    chosen = argv or list(SCENARIOS)
    unknown = [name for name in chosen if name not in SCENARIOS]
    if unknown:
        print(f"unknown scenario {unknown[0]!r}; choose from {', '.join(SCENARIOS)}", file=sys.stderr)
        return 2
    workdir = Path(tempfile.mkdtemp(prefix="jobrunner-demo-"))
    try:
        for name in chosen:
            SCENARIOS[name](workdir)
            _say()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
