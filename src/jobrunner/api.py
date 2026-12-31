"""HTTP API: submit jobs and check on them.

    POST /jobs            {"kind": ..., "payload": ..., "max_attempts": 3, "run_at_ms": ..., "priority": 0}
                          optional header Idempotency-Key: <client-chosen id>
                          201 created · 200 replay of an earlier identical request · 409 key reused
                          for a different request · 413 body too large · 422 invalid
    GET  /jobs/{id}       one job (404 if unknown)
    POST /jobs/{id}/cancel
                          200 cancelled · 202 its worker was asked to stop · 404 unknown
                          409 already finished
    GET  /jobs?state=     recent jobs, optionally filtered by state
    GET  /stats           how many jobs are in each state

It runs on this computer only and has no accounts, so like any local tool it
protects itself: it listens on 127.0.0.1, rejects Host headers other than
localhost (DNS rebinding), refuses requests that a browser sends from another
site (CSRF), grants no CORS, and caps request bodies.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from jobrunner.handlers import HANDLERS
from jobrunner.jobs import MAX_PRIORITY, MAX_TIME_MS, MIN_PRIORITY, Job, RetryPolicy, State, TransitionError
from jobrunner.store import IdempotencyConflict, JobNotFound, JobStore, StoreError
from jobrunner.worker import system_clock_ms

LOCAL_HOSTS = ["localhost", "127.0.0.1"]
MAX_BODY_BYTES = 64 * 1024
MAX_KEY_LENGTH = 200


class SubmitJob(BaseModel):
    # extra="forbid": a misspelled field is an error, not silently ignored.
    model_config = ConfigDict(extra="forbid")

    kind: str = Field(min_length=1, max_length=100)
    payload: Any = None
    max_attempts: int = Field(default=RetryPolicy().max_attempts, ge=1, le=20, strict=True)
    run_at_ms: int | None = Field(default=None, ge=0, le=MAX_TIME_MS, strict=True,
                                  description="Run no earlier than this. A time in the past means now.")
    priority: int = Field(default=0, ge=MIN_PRIORITY, le=MAX_PRIORITY, strict=True,
                          description="Higher goes first. Each point counts as a minute of waiting.")


def job_json(job: Job) -> dict:
    return {
        "job_id": job.job_id,
        "kind": job.kind,
        "state": job.state.value,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "run_after_ms": job.run_after,
        "lease_owner": job.lease_owner,
        "lease_expires_at_ms": job.lease_expires_at,
        "payload": job.payload,
        "result": job.result,
        "last_error": job.last_error,
        "idempotency_key": job.idempotency_key,
        "priority": job.priority,
        "cancel_requested": job.cancel_requested,
    }


def open_store(request: Request) -> JobStore:
    """Open this request's connection. Use it in a `with` block inside the endpoint.

    The connection is opened, used, and closed inside the endpoint body, which runs on one
    thread. An earlier version opened it in a FastAPI dependency and closed it in the
    dependency's teardown, but FastAPI can run setup and teardown on different worker
    threads, and SQLite refuses to close a connection from a thread that didn't create it.
    About one request in 20–40 then failed with a 500 (tests/test_api_server.py).
    """
    return JobStore.open(request.app.state.db_path)


def create_app(db_path: str | Path, *, clock: Callable[[], int] = system_clock_ms,
               kinds: tuple[str, ...] | None = None, allowed_hosts: list[str] | None = None) -> FastAPI:
    """Build the API for one job file, which must already exist."""
    db_path = Path(db_path)
    JobStore.open(db_path).close()  # fail at startup, not on the first request
    known_kinds = tuple(sorted(kinds or HANDLERS))

    app = FastAPI(title="Reliable Job Runner", version="0.1.0",
                  description="Submit background jobs and check their status. Times are milliseconds since the epoch.")
    app.state.db_path = db_path
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=allowed_hosts or LOCAL_HOSTS)

    @app.middleware("http")
    async def guard(request: Request, call_next):
        if request.method not in ("GET", "HEAD", "OPTIONS"):
            origin = request.headers.get("origin")
            host = request.headers.get("host", "")
            if origin is not None and origin not in (f"http://{host}", f"https://{host}"):
                return JSONResponse({"detail": "cross-site request refused"}, status_code=403)
            length = request.headers.get("content-length")
            if length is None or not length.isdigit():
                return JSONResponse({"detail": "a Content-Length header is required"}, status_code=411)
            if int(length) > MAX_BODY_BYTES:
                return JSONResponse({"detail": f"request body is larger than {MAX_BODY_BYTES} bytes"},
                                    status_code=413)
        return await call_next(request)

    @app.exception_handler(StoreError)
    async def store_error(request: Request, exc: StoreError):
        return JSONResponse({"detail": f"job file problem: {exc}"}, status_code=500)

    @app.post("/jobs", status_code=201)
    def submit(body: SubmitJob, request: Request, response: Response,
               idempotency_key: Annotated[str | None, Header(max_length=MAX_KEY_LENGTH)] = None) -> dict:
        if body.kind not in known_kinds:
            raise HTTPException(422, f"unknown job kind {body.kind!r}; known kinds: {', '.join(known_kinds)}")
        if idempotency_key is not None and not idempotency_key.strip():
            raise HTTPException(422, "Idempotency-Key must not be blank")
        try:
            with open_store(request) as store:
                job, created = store.submit(body.kind, body.payload, clock(),
                                            policy=RetryPolicy(max_attempts=body.max_attempts),
                                            idempotency_key=idempotency_key, run_at=body.run_at_ms,
                                            priority=body.priority)
        except IdempotencyConflict as exc:
            raise HTTPException(409, str(exc)) from None
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if not created:
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
        response.headers["Location"] = f"/jobs/{job.job_id}"
        return job_json(job)

    @app.get("/jobs/{job_id}")
    def get_job(job_id: int, request: Request) -> dict:
        try:
            with open_store(request) as store:
                return job_json(store.get(job_id))
        except JobNotFound:
            raise HTTPException(404, f"there is no job {job_id}") from None

    @app.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: int, request: Request, response: Response) -> dict:
        try:
            with open_store(request) as store:
                job = store.cancel(job_id, clock())
        except JobNotFound:
            raise HTTPException(404, f"there is no job {job_id}") from None
        except TransitionError as exc:
            raise HTTPException(409, str(exc)) from None
        if job.cancel_requested:
            response.status_code = 202  # accepted: the worker still has to stop
        return job_json(job)

    @app.get("/jobs")
    def list_jobs(request: Request, state: State | None = None,
                  limit: Annotated[int, Query(ge=1, le=500)] = 100) -> list[dict]:
        with open_store(request) as store:
            return [job_json(j) for j in store.list(state, limit)]

    @app.get("/stats")
    def stats(request: Request) -> dict[str, int]:
        with open_store(request) as store:
            return store.counts()

    return app
