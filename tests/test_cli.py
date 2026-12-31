import json
import signal
import subprocess
import sys
import time

import pytest

from jobrunner import JobStore, State
from jobrunner.cli import main


@pytest.fixture
def db(tmp_path, capsys):
    path = tmp_path / "jobs.db"
    assert main(["init", str(path)]) == 0
    capsys.readouterr()
    return path


def test_init_creates_a_job_file(tmp_path, capsys):
    assert main(["init", str(tmp_path / "j.db")]) == 0
    assert "created" in capsys.readouterr().out


def test_upgrade_reports_a_current_file(db, capsys):
    assert main(["upgrade", str(db)]) == 0
    assert "already up to date" in capsys.readouterr().out


def test_submit_and_status(db, capsys, tmp_path):
    assert main(["submit", str(db), "sleep", '{"seconds": 0}']) == 0
    assert capsys.readouterr().out.strip() == "submitted job 1 (queued)"
    assert main(["status", str(db)]) == 0
    assert capsys.readouterr().out.strip() == "queued: 1  running: 0  succeeded: 0  failed: 0  cancelled: 0"
    assert main(["status", str(db), "1"]) == 0
    assert capsys.readouterr().out.strip() == "job 1 (sleep): queued, attempt 0 of 5"


def test_submit_with_a_key_twice(db, capsys):
    main(["submit", str(db), "sleep", '{"seconds": 0}', "--key", "k1"])
    main(["submit", str(db), "sleep", '{"seconds": 0}', "--key", "k1"])
    assert capsys.readouterr().out.splitlines() == ["submitted job 1 (queued)", "already submitted job 1 (queued)"]
    assert main(["submit", str(db), "sleep", '{"seconds": 9}', "--key", "k1"]) == 2
    assert "already used" in capsys.readouterr().err


def test_submit_for_later_shows_when(db, capsys):
    assert main(["submit", str(db), "sleep", "{}", "--at", "2099-01-31T09:00+00:00"]) == 0
    assert "submitted job 1 (queued, not before 2099-01-31 " in capsys.readouterr().out
    with JobStore.open(db) as store:
        assert store.get(1).run_after == 4_073_533_200_000
        assert store.claim_next("w", now=4_073_533_199_999, lease_ms=1) is None
    main(["status", str(db), "1"])
    assert "not before: 2099-01-31 " in capsys.readouterr().out


def test_submit_with_a_delay_counts_from_now(db):
    before = time.time_ns() // 1_000_000
    assert main(["submit", str(db), "sleep", "{}", "--delay-ms", "60000"]) == 0
    after = time.time_ns() // 1_000_000
    with JobStore.open(db) as store:
        assert before + 60_000 <= store.get(1).run_after <= after + 60_000


@pytest.mark.parametrize(
    "extra", [["--at", "soon"], ["--delay-ms", "-1"], ["--at", "2099-01-01T00:00", "--delay-ms", "5"]]
)
def test_submit_refuses_impossible_schedules(db, extra):
    try:
        code = main(["submit", str(db), "sleep", "{}", *extra])
    except SystemExit as exc:  # argparse reports its own errors this way
        code = exc.code
    assert code == 2
    with JobStore.open(db) as store:
        assert store.counts()["queued"] == 0


def test_submit_with_a_priority(db, capsys):
    assert main(["submit", str(db), "sleep", "{}", "--priority", "-3"]) == 0
    main(["status", str(db), "1"])
    assert "priority: -3" in capsys.readouterr().out
    assert main(["submit", str(db), "sleep", "{}", "--priority", "11"]) == 2
    assert "priority must be" in capsys.readouterr().err


def test_submit_rejects_bad_json_and_unknown_kinds(db, capsys):
    assert main(["submit", str(db), "sleep", "{seconds: 0}"]) == 2
    assert "not valid JSON" in capsys.readouterr().err
    with pytest.raises(SystemExit) as exc:
        main(["submit", str(db), "sumarize_csv", "{}"])
    assert exc.value.code == 2


def test_cancel(db, capsys):
    main(["submit", str(db), "sleep", "{}"])
    main(["submit", str(db), "sleep", "{}"])
    with JobStore.open(db) as store:
        store.claim_next("worker-7", now=time.time_ns() // 1_000_000, lease_ms=30_000)
    capsys.readouterr()
    assert main(["cancel", str(db), "2"]) == 0
    assert capsys.readouterr().out.strip() == "cancelled job 2"
    assert main(["cancel", str(db), "1"]) == 0
    assert "asked worker-7 to stop job 1" in capsys.readouterr().out
    main(["status", str(db), "1"])
    assert "cancel requested" in capsys.readouterr().out
    assert main(["cancel", str(db), "9"]) == 1
    assert "there is no job 9" in capsys.readouterr().err


def test_status_of_a_missing_job(db, capsys):
    assert main(["status", str(db), "7"]) == 1
    assert "there is no job 7" in capsys.readouterr().err


def test_commands_on_a_missing_file(tmp_path, capsys):
    assert main(["status", str(tmp_path / "nope.db")]) == 1
    assert "does not exist" in capsys.readouterr().err


def test_serve_only_listens_on_this_computer():
    with pytest.raises(SystemExit) as exc:
        main(["serve", "jobs.db", "--host", "0.0.0.0"])
    assert exc.value.code == 2


def test_worker_runs_jobs_and_records_results(db, capsys, tmp_path):
    source = tmp_path / "s.csv"
    source.write_text("n\n1\n2\n", encoding="utf-8")
    payload = json.dumps({"input": str(source), "output": str(tmp_path / "o.json")})
    main(["submit", str(db), "summarize_csv", payload])
    assert main(["worker", str(db), "--max-jobs", "1", "--poll-ms", "10"]) == 0
    with JobStore.open(db) as store:
        assert store.get(1).result["numeric"]["n"]["sum"] == "3"


def _wait_for(predicate, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_finishes_the_current_job_then_exits(db, sig):
    with JobStore.open(db) as store:
        store.submit("sleep", {"seconds": 1.5}, now=0)  # the job that's running when the signal arrives
        store.submit("sleep", {"seconds": 0}, now=0)  # must not be started after the signal

    proc = subprocess.Popen([sys.executable, "-m", "jobrunner.cli", "worker", str(db), "--poll-ms", "50"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        def first_job_running():
            with JobStore.open(db) as store:
                return store.get(1).state is State.RUNNING

        assert _wait_for(first_job_running), "the worker never started the first job"
        proc.send_signal(sig)
        _, err = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()

    assert proc.returncode == 0, err
    assert f"received {sig.name}; finishing the current job" in err
    with JobStore.open(db) as store:
        assert store.get(1).state is State.SUCCEEDED  # finished and recorded despite the signal
        assert store.get(2).state is State.QUEUED  # never started


def test_readme_session_matches_real_output(tmp_path, capsys, monkeypatch):
    # Replays the README's quick-start session and compares what the commands print.
    import re
    from pathlib import Path

    readme = (Path(__file__).resolve().parent.parent / "README.md").read_text(encoding="utf-8")
    session = re.search(r"```console\n(.*?)```", readme, re.S).group(1)
    monkeypatch.chdir(tmp_path)
    Path("sales.csv").write_text("id,city,amount\n1,Boston,19.99\n2,Austin,5.01\n3,Denver,-2.00\n", encoding="utf-8")

    expected, actual = [], []
    for block in session.split("$ ")[1:]:
        command, *shown = block.rstrip("\n").split("\n")
        argv = __import__("shlex").split(command)[1:]
        assert main(argv) == 0, command
        printed = capsys.readouterr()
        # Log lines go to stderr with timestamps; the README shows them without, so compare stdout only.
        expected += [line for line in shown if not line.startswith(("INFO ", "WARNING ", "worker worker-1 running"))]
        actual += printed.out.splitlines()
    assert actual == expected
