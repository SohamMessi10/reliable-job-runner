import pytest
from fastapi.testclient import TestClient

from jobrunner import JobStore, State
from jobrunner.api import MAX_BODY_BYTES, create_app

BASE = "http://127.0.0.1"  # requests look like a client on this computer
NOW = 1_700_000_000_000


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "jobs.db"
    JobStore.open(path, create=True).close()
    return path


@pytest.fixture
def client(db):
    with TestClient(create_app(db, clock=lambda: NOW), base_url=BASE) as client:
        yield client


def post(client, body, key=None, **headers):
    if key is not None:
        headers["Idempotency-Key"] = key
    return client.post("/jobs", json=body, headers=headers)


SLEEP = {"kind": "sleep", "payload": {"seconds": 0}}


# --- submitting -------------------------------------------------------------


def test_submit_creates_a_queued_job(client):
    response = post(client, SLEEP | {"max_attempts": 2})
    assert response.status_code == 201
    assert response.headers["location"] == "/jobs/1"
    assert response.json() == {
        "job_id": 1, "kind": "sleep", "state": "queued", "attempts": 0, "max_attempts": 2,
        "run_after_ms": NOW, "lease_owner": None, "lease_expires_at_ms": None,
        "payload": {"seconds": 0}, "result": None, "last_error": None, "idempotency_key": None, "priority": 0,
        "cancel_requested": False,
    }


def test_same_key_and_request_replays_the_original_job(client):
    first = post(client, SLEEP, key="order-17")
    again = post(client, SLEEP, key="order-17")
    assert (first.status_code, again.status_code) == (201, 200)
    assert again.headers["idempotent-replayed"] == "true"
    assert "idempotent-replayed" not in first.headers
    assert again.json() == first.json()
    assert client.get("/stats").json()["queued"] == 1


def test_reused_key_with_a_different_request_is_a_conflict(client):
    post(client, SLEEP, key="order-17")
    response = post(client, {"kind": "sleep", "payload": {"seconds": 9}}, key="order-17")
    assert response.status_code == 409
    assert "already used for job 1" in response.json()["detail"]
    assert client.get("/stats").json()["queued"] == 1


def test_a_job_can_be_scheduled(client):
    response = post(client, SLEEP | {"run_at_ms": NOW + 60_000})
    assert (response.status_code, response.json()["run_after_ms"]) == (201, NOW + 60_000)
    assert post(client, SLEEP | {"run_at_ms": 5}).json()["run_after_ms"] == NOW  # the past means now


def test_a_job_can_be_urgent(client, db):
    post(client, SLEEP)
    assert post(client, SLEEP | {"priority": 10}).json()["priority"] == 10
    with JobStore.open(db) as store:
        assert store.claim_next("w", now=NOW, lease_ms=30_000).job_id == 2


def test_requests_without_a_key_are_independent(client):
    post(client, SLEEP)
    post(client, SLEEP)
    assert client.get("/stats").json()["queued"] == 2


@pytest.mark.parametrize(
    "body, detail",
    [
        ({"kind": "sumarize_csv", "payload": {}}, "unknown job kind 'sumarize_csv'"),
        ({"kind": "sleep", "paylod": {}}, "Extra inputs are not permitted"),
        ({"payload": {}}, "Field required"),
        ({"kind": "", "payload": {}}, "at least 1 character"),
        ({"kind": "sleep", "max_attempts": 0}, "greater than or equal to 1"),
        ({"kind": "sleep", "max_attempts": 21}, "less than or equal to 20"),
        ({"kind": "sleep", "max_attempts": "3"}, "valid integer"),
        ({"kind": "sleep", "priority": 11}, "less than or equal to 10"),
        ({"kind": "sleep", "priority": 1.0}, "valid integer"),
        ({"kind": "sleep", "run_at_ms": -1}, "greater than or equal to 0"),
        ({"kind": "sleep", "run_at_ms": 10**18}, "less than or equal to"),
    ],
)
def test_invalid_submissions_are_422(client, body, detail):
    response = post(client, body)
    assert response.status_code == 422
    assert detail in str(response.json()["detail"])
    assert client.get("/stats").json()["queued"] == 0


def test_blank_or_huge_idempotency_key_is_refused(client):
    assert post(client, SLEEP, key="   ").status_code == 422
    assert post(client, SLEEP, key="k" * 201).status_code == 422


def test_body_too_large_is_413(client):
    response = post(client, {"kind": "sleep", "payload": "x" * (MAX_BODY_BYTES + 1)})
    assert response.status_code == 413
    assert client.get("/stats").json()["queued"] == 0


def test_body_without_content_length_is_411(client):
    def chunks():
        yield b'{"kind": "sleep", "payload": {"seconds": 0}}'

    response = client.post("/jobs", content=chunks(), headers={"content-type": "application/json"})
    assert response.status_code == 411


# --- reading ----------------------------------------------------------------


def test_get_job_and_404(client):
    post(client, SLEEP)
    assert client.get("/jobs/1").json()["state"] == "queued"
    assert client.get("/jobs/99").status_code == 404


def test_list_filters_by_state_and_limits(client, db):
    for _ in range(3):
        post(client, SLEEP)
    with JobStore.open(db) as store:
        store.claim_next("w", now=NOW, lease_ms=30_000)
    assert [j["job_id"] for j in client.get("/jobs?state=queued").json()] == [2, 3]
    assert [j["job_id"] for j in client.get("/jobs?state=running").json()] == [1]
    assert len(client.get("/jobs?limit=2").json()) == 2
    assert client.get("/jobs?state=paused").status_code == 422
    assert client.get("/jobs?limit=0").status_code == 422


def cancel(client, job_id, **headers):
    # An empty body, but still a POST: browsers and curl send Content-Length: 0.
    return client.post(f"/jobs/{job_id}/cancel", headers=headers)


def test_cancel_a_queued_job(client):
    post(client, SLEEP)
    response = cancel(client, 1)
    assert (response.status_code, response.json()["state"]) == (200, "cancelled")
    assert cancel(client, 1).status_code == 200  # a retried request is harmless
    assert client.get("/stats").json()["cancelled"] == 1


def test_cancel_a_running_job_is_accepted_not_done(client, db):
    post(client, SLEEP)
    with JobStore.open(db) as store:
        store.claim_next("w", now=NOW, lease_ms=30_000)
    response = cancel(client, 1)
    assert response.status_code == 202
    assert (response.json()["state"], response.json()["cancel_requested"]) == ("running", True)


def test_cancel_refuses_finished_unknown_and_cross_site(client, db):
    post(client, SLEEP)
    assert cancel(client, 1, Origin="http://evil.example").status_code == 403
    with JobStore.open(db) as store:
        store.complete(1, store.claim_next("w", now=NOW, lease_ms=30_000).token, now=NOW)
    response = cancel(client, 1)
    assert (response.status_code, response.json()["detail"]) == (409, "job 1 already succeeded")
    assert cancel(client, 9).status_code == 404


def test_stats(client):
    post(client, SLEEP)
    assert client.get("/stats").json() == {"queued": 1, "running": 0, "succeeded": 0, "failed": 0, "cancelled": 0}


def test_status_reflects_the_worker(client, db):
    from jobrunner import Worker
    from jobrunner.handlers import HANDLERS

    post(client, SLEEP)
    with JobStore.open(db) as store:
        Worker(store, HANDLERS, clock=lambda: NOW, sleep=lambda s: None).run_once()
    job = client.get("/jobs/1").json()
    assert (job["state"], job["result"], job["attempts"]) == ("succeeded", {"slept": 0}, 1)


def test_docs_are_served(client):
    assert client.get("/docs").status_code == 200
    assert "/jobs" in client.get("/openapi.json").json()["paths"]


# --- local-only protections -------------------------------------------------


def test_cross_site_post_is_refused(client):
    response = post(client, SLEEP, Origin="http://evil.example")
    assert response.status_code == 403
    assert client.get("/stats").json()["queued"] == 0


def test_same_origin_post_is_allowed(client):
    assert post(client, SLEEP, Origin=BASE).status_code == 201


def test_unexpected_host_is_refused(db):
    with TestClient(create_app(db), base_url="http://attacker.example") as client:
        assert client.get("/stats").status_code == 400


def test_no_cors_permission_is_granted(client):
    response = client.get("/stats", headers={"Origin": "http://evil.example"})
    assert "access-control-allow-origin" not in response.headers


def test_app_needs_an_existing_job_file(tmp_path):
    from jobrunner import StoreError

    with pytest.raises(StoreError, match="does not exist"):
        create_app(tmp_path / "missing.db")


def test_damaged_file_is_a_clear_500(client, db):
    import sqlite3

    post(client, SLEEP)
    sqlite3.connect(db).execute("PRAGMA user_version = 99").connection.commit()
    response = client.get("/stats")
    assert response.status_code == 500
    assert "job file problem" in response.json()["detail"]


def test_api_can_be_limited_to_some_kinds(db):
    with TestClient(create_app(db, kinds=("sleep",)), base_url=BASE) as client:
        assert post(client, {"kind": "summarize_csv", "payload": {}}).status_code == 422
        assert post(client, SLEEP).status_code == 201


def test_job_state_enum_matches_the_api(client):
    assert set(client.get("/stats").json()) == {s.value for s in State}
