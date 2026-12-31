"""Reliable Job Runner: a background job queue with retries, leases, and crash recovery."""

from jobrunner.jobs import (
    Job,
    RetryPolicy,
    State,
    TransitionError,
    cancel,
    check_invariants,
    claim,
    complete,
    expire_lease,
    extend_lease,
    fail,
    stop_cancelled,
    submit,
)
from jobrunner.store import SCHEMA_VERSION, IdempotencyConflict, JobNotFound, JobStore, StoreError
from jobrunner.worker import Cancelled, JobContext, Outcome, Permanent, Retryable, Worker

__all__ = [
    "Cancelled",
    "JobContext",
    "Outcome",
    "Permanent",
    "Retryable",
    "Worker",
    "SCHEMA_VERSION",
    "IdempotencyConflict",
    "JobNotFound",
    "JobStore",
    "StoreError",
    "Job",
    "RetryPolicy",
    "State",
    "TransitionError",
    "cancel",
    "check_invariants",
    "claim",
    "complete",
    "expire_lease",
    "extend_lease",
    "fail",
    "stop_cancelled",
    "submit",
]
__version__ = "0.1.0"
