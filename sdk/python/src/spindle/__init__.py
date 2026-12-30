"""Python client for the spindle job queue."""

from spindle._async import AsyncSpindle
from spindle._jobs import Job, Task, current_job
from spindle._protocol import (
    AuthError,
    DeadJob,
    Rejected,
    SpindleError,
    Stats,
    Unavailable,
)
from spindle._sync import Spindle

__all__ = [
    "AsyncSpindle",
    "AuthError",
    "DeadJob",
    "Job",
    "Rejected",
    "Spindle",
    "SpindleError",
    "Stats",
    "Task",
    "Unavailable",
    "current_job",
]
