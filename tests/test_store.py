import json
import sqlite3
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from jobrunner import (
    IdempotencyConflict,
    JobNotFound,
    JobStore,
    RetryPolicy,
    State,
    StoreError,
    TransitionError,
    check_invariants,
)
from jobrunner import store as store_module

LEASE = 30_000
HALF = lambda: 0.5  # noqa: E731
POLICY = RetryPolicy(max_attempts=3, base_delay_ms=1_000, max_delay_ms=10_000)
RACE_WORKER = Path(__file__).resolve().parent / "race_worker.py"


@pytest.fixture
def path(tmp_path):
    return tmp_path / "jobs.db"


@pytest.fixture
def store(path):
    with JobStore.open(path, create=True) as store:
        yield store


def raw(path):
    return sqlite3.connect(path, isolation_level=None)


# --- opening ----------------------------------------------------------------


def test_open_missing_file_without_create_makes_nothing(path):
    with pytest.raises(StoreError, match="does not exist"):
        JobStore.open(path)
    assert not path.exists()


def test_new_file_uses_wal_and_survives_reopening(path):
    with JobStore.open(path, create=True) as store:
        store.submit("email", {"to": "a@example.com"}, now=0)
    assert raw(path).execute("PRAGMA journal_mode").fetchone() == ("wal",)
    with JobStore.open(path) as store:
        assert store.get(1).payload == {"to": "a@example.com"}


def test_open_rejects_other_files(path, tmp_path):
    path.write_text("not a database " * 100)
    with pytest.raises(StoreError, match="not a SQLite database"):
        JobStore.open(path)
    other = tmp_path / "other.db"
    raw(other).execute("CREATE TABLE notes (t TEXT)")
    with pytest.raises(StoreError, match="not a job runner file"):
        JobStore.open(other)


# --- files from older versions ----------------------------------------------

# The version 1 table, exactly as released. Don't edit it to follow the current one.
SCHEMA_V1 = """
CREATE TABLE jobs (
    job_id           INTEGER PRIMARY KEY,
    kind             TEXT NOT NULL CHECK (length(kind) > 0 AND kind = trim(kind)),
    payload          TEXT NOT NULL CHECK (json_valid(payload)),
    state            TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed')),
    attempts         INTEGER NOT NULL CHECK (attempts >= 0),
    max_attempts     INTEGER NOT NULL CHECK (max_attempts >= 1),
    run_after        INTEGER NOT NULL CHECK (run_after >= 0),
    lease_owner      TEXT,
    lease_expires_at INTEGER,
    result           TEXT CHECK (result IS NULL OR json_valid(result)),
    last_error       TEXT,
    idempotency_key  TEXT UNIQUE CHECK (idempotency_key IS NULL OR length(trim(idempotency_key)) > 0),
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    CHECK (attempts <= max_attempts),
    CHECK ((state = 'running') = (lease_owner IS NOT NULL)),
    CHECK ((state = 'running') = (lease_expires_at IS NOT NULL)),
    CHECK (state <> 'running' OR attempts >= 1),
    CHECK (state <> 'queued' OR attempts < max_attempts),
    CHECK (state <> 'failed' OR last_error IS NOT NULL),
    CHECK (state <> 'succeeded' OR last_error IS NULL)
) STRICT;
CREATE INDEX jobs_runnable ON jobs (run_after, job_id) WHERE state = 'queued';
CREATE INDEX jobs_leases ON jobs (lease_expires_at) WHERE state = 'running';
INSERT INTO jobs VALUES
    (1, 'k', '{"n":1}', 'succeeded', 1, 3, 0, NULL, NULL, '"done"', NULL, 'key-1', 0, 5),
    (2, 'k', '{"n":2}', 'failed',    3, 3, 0, NULL, NULL, NULL, 'boom', NULL, 0, 6),
    (3, 'k', '{"n":3}', 'running',   1, 3, 0, 'old-worker', 900, NULL, NULL, NULL, 0, 7),
    (4, 'k', '{"n":4}', 'queued',    0, 3, 50, NULL, NULL, NULL, NULL, 'key-4', 0, 0);
PRAGMA user_version = 1;
"""


@pytest.fixture
def old_file(path):
    conn = raw(path)
    conn.executescript(SCHEMA_V1)
    conn.close()
    return path


def test_an_older_file_is_refused_with_the_command_that_fixes_it(old_file):
    with pytest.raises(StoreError, match="run: jobrunner upgrade"):
        JobStore.open(old_file)


def test_upgrading_keeps_every_job(old_file):
    columns = store_module._V1_COLUMNS
    before = raw(old_file).execute(f"SELECT {columns} FROM jobs ORDER BY job_id").fetchall()
    assert JobStore.upgrade(old_file) is True
    assert raw(old_file).execute(f"SELECT {columns} FROM jobs ORDER BY job_id").fetchall() == before
    with JobStore.open(old_file) as store:
        for job in store.list():
            check_invariants(job)
            assert (job.priority, job.cancel_requested) == (0, False)
        # The job a worker held when it was upgraded still recovers, and the new features work.
        assert [j.job_id for j in store.recover_expired(900, POLICY, HALF)] == [3]
        assert store.submit("k", {"n": 4}, now=0, idempotency_key="key-4") == (store.get(4), False)
        assert store.submit("k", {}, now=60, priority=5)[0].job_id == 5
        assert store.claim_next("w", 60, LEASE).job_id == 5
        assert store.cancel(4, now=60).state is State.CANCELLED


def test_an_upgraded_file_has_the_same_schema_as_a_new_one(old_file, tmp_path):
    JobStore.upgrade(old_file)
    JobStore.open(tmp_path / "new.db", create=True).close()
    schema = "SELECT type, name, sql FROM sqlite_schema ORDER BY type, name"
    assert raw(old_file).execute(schema).fetchall() == raw(tmp_path / "new.db").execute(schema).fetchall()


def test_upgrading_again_does_nothing(old_file):
    JobStore.upgrade(old_file)
    assert JobStore.upgrade(old_file) is False


def test_a_failed_upgrade_changes_nothing(old_file, monkeypatch):
    before = old_file.read_bytes()
    monkeypatch.setattr(store_module, "_V1_COLUMNS", "job_id, no_such_column")
    with pytest.raises(StoreError, match="could not be upgraded"):
        JobStore.upgrade(old_file)
    assert old_file.read_bytes() == before


def test_upgrade_refuses_other_files(path, tmp_path):
    with pytest.raises(StoreError, match="does not exist"):
        JobStore.upgrade(path)
    raw(path).execute("CREATE TABLE notes (t TEXT)")
    with pytest.raises(StoreError, match="not a job runner file"):
        JobStore.upgrade(path)
    (tmp_path / "text").write_text("not a database " * 100)
    with pytest.raises(StoreError, match="could not be upgraded"):
        JobStore.upgrade(tmp_path / "text")


# --- submitting -------------------------------------------------------------


def test_submit_and_get(store):
    job, created = store.submit("summarize_csv", {"path": "data.csv"}, now=100, policy=POLICY)
    assert created and job.job_id == 1
    assert store.get(1) == job
    assert (job.state, job.run_after, job.max_attempts) == (State.QUEUED, 100, 3)


def test_ids_increase(store):
    assert [store.submit("k", i, now=0)[0].job_id for i in range(3)] == [1, 2, 3]


def test_same_idempotency_key_and_request_returns_the_existing_job(store):
    first, created = store.submit("charge", {"amount": 500, "user": 7}, now=0, idempotency_key="req-42")
    again, created_again = store.submit("charge", {"user": 7, "amount": 500}, now=99, idempotency_key="req-42")
    assert created and not created_again
    assert again == first  # key order in the payload doesn't matter
    assert store.counts()["queued"] == 1


def test_reusing_a_key_for_a_different_request_is_refused(store):
    store.submit("charge", {"amount": 500}, now=0, idempotency_key="req-42")
    with pytest.raises(IdempotencyConflict, match="already used for job 1"):
        store.submit("charge", {"amount": 9_999}, now=1, idempotency_key="req-42")
    with pytest.raises(IdempotencyConflict):
        store.submit("refund", {"amount": 500}, now=1, idempotency_key="req-42")
    assert store.counts()["queued"] == 1


def test_idempotent_return_reflects_current_state(store):
    store.submit("k", {}, now=0, idempotency_key="x")
    job = store.claim_next("w", now=1, lease_ms=LEASE)
    store.complete(job.job_id, job.token, now=2, result="ok")
    again, created = store.submit("k", {}, now=3, idempotency_key="x")
    assert not created and again.state is State.SUCCEEDED and again.result == "ok"


@pytest.mark.parametrize("payload", [float("nan"), {"x": float("inf")}, {1, 2}, object()])
def test_payload_must_be_json(store, payload):
    with pytest.raises(ValueError, match="must be JSON"):
        store.submit("k", payload, now=0)
    assert store.counts()["queued"] == 0


@pytest.mark.parametrize("key", ["", "   "])
def test_blank_idempotency_keys_are_refused(store, key):
    with pytest.raises(ValueError, match="idempotency key"):
        store.submit("k", {}, now=0, idempotency_key=key)


# --- claiming ---------------------------------------------------------------


def test_claim_next_takes_the_job_waiting_longest(store):
    store.submit("k", "late", now=500)
    store.submit("k", "early", now=100)
    assert store.claim_next("w", now=1_000, lease_ms=LEASE).payload == "early"


def test_claim_next_skips_jobs_that_are_not_due(store):
    store.submit("k", "future", now=5_000)
    assert store.claim_next("w", now=4_999, lease_ms=LEASE) is None
    assert store.claim_next("w", now=5_000, lease_ms=LEASE).payload == "future"


def test_a_job_scheduled_for_later_waits_and_survives_reopening(store, path):
    store.submit("k", "later", now=0, run_at=5_000)
    store.submit("k", "now", now=1)
    with JobStore.open(path) as reopened:
        assert reopened.claim_next("w", now=4_999, lease_ms=LEASE).payload == "now"
        assert reopened.claim_next("w", now=4_999, lease_ms=LEASE) is None
        assert reopened.claim_next("w", now=5_000, lease_ms=LEASE).payload == "later"


def test_resubmitting_with_a_key_keeps_the_original_schedule(store):
    store.submit("k", {}, now=0, run_at=5_000, idempotency_key="x")
    again, created = store.submit("k", {}, now=10, run_at=5_010, idempotency_key="x")
    assert not created and again.run_after == 5_000


def test_urgent_jobs_go_first(store):
    for priority in (0, -1, 5):
        store.submit("k", priority, now=0, priority=priority)
    assert [store.claim_next("w", 0, LEASE).payload for _ in range(3)] == [5, 0, -1]


def test_a_steady_stream_of_urgent_jobs_cannot_starve_an_ordinary_one(store):
    # One worker, one job a second, and a new top-priority job every second.
    store.submit("k", "ordinary", now=0)
    for second in range(1_000):
        now = second * 1_000
        store.submit("k", "urgent", now=now, priority=10)
        if store.claim_next("w", now, LEASE).payload == "ordinary":
            break
    assert now == 600_000  # exactly the ten-minute head start; the older job wins the tie


def test_a_high_priority_does_not_make_a_scheduled_job_early(store):
    store.submit("k", "urgent but later", now=0, run_at=5_000, priority=10)
    store.submit("k", "now", now=0, priority=-10)
    assert store.claim_next("w", 4_999, LEASE).payload == "now"
    assert store.claim_next("w", 4_999, LEASE) is None


def test_claiming_reads_jobs_in_order_instead_of_sorting_them(store):
    plan = " ".join(row[3] for row in store._conn.execute(
        f"EXPLAIN QUERY PLAN SELECT * FROM jobs WHERE state = 'queued' AND run_after <= ? "
        f"ORDER BY {store_module._RANK}, job_id LIMIT 1", (0,)))
    assert "jobs_runnable" in plan
    assert "TEMP B-TREE" not in plan


def test_a_cancelled_job_is_never_claimed(store):
    store.submit("k", 1, now=0)
    store.submit("k", 2, now=0)
    assert store.cancel(1, now=1).state is State.CANCELLED
    assert store.claim_next("w", 1, LEASE).job_id == 2
    assert store.claim_next("w", 1, LEASE) is None
    assert store.counts()["cancelled"] == 1


def test_a_cancel_request_reaches_the_worker_and_survives_its_death(store, path):
    store.submit("k", {}, now=0, policy=POLICY)
    job = store.claim_next("w", 0, LEASE)
    with JobStore.open(path) as client:
        assert client.cancel(1, now=5).cancel_requested
    assert store.extend_lease(1, job.token, 10, LEASE).cancel_requested  # how the worker hears of it
    [recovered] = store.recover_expired(10 + LEASE, POLICY, HALF)  # it never stopped: it died
    assert recovered == store.get(1) and recovered.state is State.CANCELLED


def test_cancelling_an_unknown_or_finished_job_is_refused(store):
    with pytest.raises(JobNotFound):
        store.cancel(1, now=0)
    store.submit("k", {}, now=0)
    store.complete(1, store.claim_next("w", 0, LEASE).token, 1)
    with pytest.raises(TransitionError, match="already succeeded"):
        store.cancel(1, now=2)


def test_claim_next_by_kind(store):
    store.submit("email", 1, now=0)
    store.submit("report", 2, now=0)
    assert store.claim_next("w", now=1, lease_ms=LEASE, kinds=("report",)).kind == "report"


def test_a_claimed_job_is_not_handed_out_twice(store):
    store.submit("k", {}, now=0)
    assert store.claim_next("a", now=1, lease_ms=LEASE) is not None
    assert store.claim_next("b", now=2, lease_ms=LEASE) is None


# --- completing, failing, recovering ----------------------------------------


def test_complete_stores_the_result(store):
    store.submit("k", {}, now=0)
    job = store.claim_next("w", now=1, lease_ms=LEASE)
    store.complete(job.job_id, job.token, now=2, result={"rows": 42, "ok": True})
    assert store.get(job.job_id).result == {"rows": 42, "ok": True}


def test_result_must_be_json_and_nothing_changes_if_it_is_not(store):
    store.submit("k", {}, now=0)
    job = store.claim_next("w", now=1, lease_ms=LEASE)
    with pytest.raises(ValueError, match="must be JSON"):
        store.complete(job.job_id, job.token, now=2, result={"when": object()})
    assert store.get(job.job_id) == job


def test_retry_then_permanent_failure(store):
    store.submit("k", {}, now=0, policy=POLICY)
    job = store.claim_next("w", now=0, lease_ms=LEASE)
    retry = store.fail(job.job_id, job.token, now=10, error="timeout", retryable=True, policy=POLICY, rand=HALF)
    assert (retry.state, retry.run_after) == (State.QUEUED, 510)
    job = store.claim_next("w", now=510, lease_ms=LEASE)
    failed = store.fail(job.job_id, job.token, now=520, error="bad input", retryable=False)
    assert (store.get(1).state, store.get(1).last_error, failed.attempts) == (State.FAILED, "bad input", 2)


def test_recover_expired_returns_only_expired_jobs(store):
    for i in range(3):
        store.submit("k", i, now=0)
    a = store.claim_next("a", now=0, lease_ms=10_000)
    b = store.claim_next("b", now=0, lease_ms=50_000)
    recovered = store.recover_expired(now=20_000, rand=HALF)
    assert [j.job_id for j in recovered] == [a.job_id]
    assert store.get(a.job_id).state is State.QUEUED
    assert store.get(b.job_id).state is State.RUNNING


def test_stale_worker_is_refused_and_nothing_changes(store):
    store.submit("k", {}, now=0)
    old = store.claim_next("slow", now=0, lease_ms=LEASE)
    store.recover_expired(now=LEASE, rand=HALF)
    new = store.claim_next("fast", now=LEASE + 1_000, lease_ms=LEASE)
    with pytest.raises(TransitionError, match="stale token 1"):
        store.complete(old.job_id, old.token, now=LEASE + 1_001, result="from slow")
    assert store.get(new.job_id) == new


def test_unknown_job(store):
    with pytest.raises(JobNotFound):
        store.get(99)
    with pytest.raises(JobNotFound):
        store.complete(99, 1, now=0)


def test_list_and_counts(store):
    for i in range(3):
        store.submit("k", i, now=0)
    store.claim_next("w", now=0, lease_ms=LEASE)
    assert store.counts() == {"queued": 2, "running": 1, "succeeded": 0, "failed": 0, "cancelled": 0}
    assert [j.job_id for j in store.list(State.QUEUED)] == [2, 3]
    assert len(store.list()) == 3


# --- the database protects itself -------------------------------------------


@pytest.mark.parametrize(
    "update",
    [
        "state = 'running'",  # running without a lease
        "lease_owner = 'w'",  # a lease on a queued job
        "attempts = max_attempts",  # queued with no attempts left
        "state = 'failed'",  # failed without an error
        "attempts = -1",
        "state = 'paused'",
        "payload = 'not json'",
        "kind = ' padded'",
        "priority = 11",
        "cancel_requested = 1",  # only a running job has a worker to ask
    ],
)
def test_schema_rejects_impossible_jobs(store, path, update):
    store.submit("k", {}, now=0)
    with pytest.raises(sqlite3.IntegrityError):
        raw(path).execute(f"UPDATE jobs SET {update} WHERE job_id = 1")


def test_duplicate_idempotency_key_is_refused_by_the_database(store, path):
    store.submit("k", {}, now=0, idempotency_key="x")
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        raw(path).execute(
            "INSERT INTO jobs (job_id, kind, payload, state, attempts, max_attempts, run_after, "
            "idempotency_key, created_at, updated_at) VALUES (2, 'k', '{}', 'queued', 0, 3, 0, 'x', 0, 0)"
        )


def test_update_is_refused_if_the_row_changed_underneath(store, path):
    # Simulate a write that bypassed the lock: the job changes between our read and our write.
    from jobrunner import jobs as pure

    store.submit("k", {}, now=0)
    before = store.get(1)
    raw(path).execute("UPDATE jobs SET state = 'running', attempts = 1, lease_owner = 'other', lease_expires_at = 99")
    after = pure.claim(before, "me", 0, LEASE)
    store._conn.execute("BEGIN IMMEDIATE")
    with pytest.raises(StoreError, match="changed underneath"):
        store_module._save(store._conn, before, after, now=0)
    store._conn.execute("ROLLBACK")
    assert store.get(1).lease_owner == "other"


# --- racing workers in separate processes -----------------------------------


def run_race(path, signals, workers, n_jobs):
    """Start `workers` competing processes on `n_jobs` jobs; return (claims per worker, all claims)."""
    import time

    with JobStore.open(path, create=True) as store:
        for i in range(n_jobs):
            store.submit("k", i, now=0)
    signals.mkdir()
    procs = [
        subprocess.Popen([sys.executable, str(RACE_WORKER), str(path), f"w{i}", str(signals)],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for i in range(workers)
    ]
    deadline = time.monotonic() + 60
    while len(list(signals.glob("ready-*"))) < workers:  # wait until every worker is ready...
        assert time.monotonic() < deadline, "workers never became ready"
        assert all(p.poll() is None for p in procs), "a worker exited early"
        time.sleep(0.005)
    (signals / "go").touch()  # ...then release them all at once
    per_worker, claims = {}, []
    for i, proc in enumerate(procs):
        out, err = proc.communicate(timeout=120)
        assert proc.returncode == 0, err
        per_worker[f"w{i}"] = json.loads(out)
        claims.extend(per_worker[f"w{i}"])
    return per_worker, claims


@pytest.mark.parametrize("workers, n_jobs", [(4, 120), (8, 160)])
def test_racing_processes_claim_each_job_exactly_once(path, tmp_path, workers, n_jobs):
    per_worker, claims = run_race(path, tmp_path / "signals", workers, n_jobs)

    counts = Counter(claims)
    assert sorted(counts) == list(range(1, n_jobs + 1))  # every job was claimed...
    assert max(counts.values()) == 1  # ...by exactly one worker
    # The race was real: several workers competed and none drained the queue alone. (Not
    # "every worker": on a machine with few CPUs the scheduler can starve one process.)
    assert sum(1 for ids in per_worker.values() if ids) >= 3
    assert max(len(ids) for ids in per_worker.values()) <= 0.6 * n_jobs
    with JobStore.open(path) as store:
        assert store.counts()["succeeded"] == n_jobs
        assert all(j.attempts == 1 for j in store.list(limit=n_jobs))


# --- random histories stay valid in the database (Hypothesis) ---------------

steps = st.lists(
    st.one_of(
        st.tuples(st.just("submit"), st.sampled_from([None, "k1", "k2"])),
        st.tuples(st.just("claim"), st.sampled_from(["a", "b"])),
        st.tuples(st.just("complete"), st.integers(1, 4), st.integers(0, 5)),
        st.tuples(st.just("fail"), st.integers(1, 4), st.integers(0, 5), st.booleans()),
        st.tuples(st.just("wait"), st.one_of(st.integers(0, 2_000), st.integers(LEASE, 2 * LEASE))),
        st.tuples(st.just("recover")),
        st.tuples(st.just("cancel"), st.integers(1, 4)),
        st.tuples(st.just("stop"), st.integers(1, 4), st.integers(0, 5)),
    ),
    max_size=40,
)


@settings(suppress_health_check=[HealthCheck.function_scoped_fixture], max_examples=60)
@given(steps)
def test_random_operations_keep_every_stored_job_valid(tmp_path, ops):
    path = tmp_path / f"h{abs(hash(str(ops)))}.db"
    for leftover in (path, Path(f"{path}-wal"), Path(f"{path}-shm")):
        leftover.unlink(missing_ok=True)
    now = 0
    with JobStore.open(path, create=True) as store:
        for op in ops:
            try:
                if op[0] == "submit":
                    store.submit("k", {}, now, policy=POLICY, idempotency_key=op[1])
                elif op[0] == "claim":
                    store.claim_next(op[1], now, LEASE)
                elif op[0] == "complete":
                    store.complete(op[1], op[2], now, "ok")
                elif op[0] == "fail":
                    store.fail(op[1], op[2], now, "boom", retryable=op[3], policy=POLICY, rand=HALF)
                elif op[0] == "cancel":
                    store.cancel(op[1], now)
                elif op[0] == "stop":
                    store.stop_cancelled(op[1], op[2], now)
                elif op[0] == "wait":
                    now += op[1]
                else:
                    store.recover_expired(now, POLICY, HALF)
            except (TransitionError, JobNotFound):
                pass
            for job in store.list(limit=1_000):
                check_invariants(job)
