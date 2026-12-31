"""Run every failure demo for real (processes, signals, real time) and check what it shows.

These keep the claims in the README true. They take about a minute in total.
"""

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "examples" / "failure_demos.py"
spec = importlib.util.spec_from_file_location("failure_demos", SCRIPT)
demos = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demos)


def test_killed_worker_job_is_recovered_within_one_lease(tmp_path):
    result = demos.kill_mid_job(tmp_path, lease_ms=1_500)
    assert result["state"] == "succeeded"
    assert result["attempts"] == 2  # the killed attempt, then the recovery
    # A lease runs from the last heartbeat, which came before the kill, so recovery comes
    # within one lease of the kill (plus a little polling slack).
    assert result["recovered_after_ms"] <= result["lease_ms"] + 500


def test_stale_worker_is_refused_while_the_new_attempt_runs(tmp_path):
    result = demos.stale_worker(tmp_path, lease_ms=300)
    assert result["refused"] is True
    assert "stale token 1 for job 1: attempt 2 owns it now" in result["reason"]
    assert result["result"] == {"by": "fast-worker"}


def test_retries_follow_backoff_and_stop_at_the_limit(tmp_path):
    result = demos.retries(tmp_path, base_delay_ms=300, max_delay_ms=2_000)
    flaky = result["fails twice"]
    assert (flaky["state"], flaky["attempts"]) == ("succeeded", 3)
    assert flaky["result"] == {"succeeded_on_attempt": 3}
    assert len(flaky["gaps_ms"]) == 2
    for gap, ceiling in zip(flaky["gaps_ms"], flaky["ceilings_ms"]):
        assert gap <= ceiling + 300  # jitter keeps the wait below the ceiling; slack covers polling

    never = result["never succeeds"]
    assert (never["state"], never["attempts"]) == ("failed", 3)
    assert never["last_error"] == "simulated outage on attempt 3"


def test_duplicate_submission_creates_one_job(tmp_path):
    result = demos.duplicate_submission(tmp_path)
    assert result["statuses"] == [201, 200, 409]
    assert result["replayed"] == "true"
    assert result["same_job"] is True
    assert result["jobs_created"] == 1


def test_a_running_job_stops_soon_after_it_is_cancelled(tmp_path):
    result = demos.cancel_running(tmp_path)
    assert (result["state"], result["attempts"]) == ("cancelled", 1)
    assert result["stopped_after_ms"] <= 3_000  # one heartbeat (1 s) plus slack, not the job's 30 s
    assert result["next_job"] == "succeeded"  # the worker survived and moved on


@pytest.mark.parametrize("n_jobs", [40])
def test_more_workers_help_when_jobs_wait(tmp_path, n_jobs):
    result = demos.throughput(tmp_path, worker_counts=(1, 4), workloads=((0.05, n_jobs),))
    rates = result["jobs_per_second"]["50 ms jobs"]
    assert rates[4] >= 1.8 * rates[1]  # waiting jobs overlap across worker processes
