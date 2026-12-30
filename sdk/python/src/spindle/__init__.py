"""Python client for the spindle job queue."""

from spindle._jobs import Job, Task, current_job
from spindle._protocol import (
    AuthError,
    DeadJob,
    Rejected,
    SpindleError,
    Stats,
    Unavailable,
)

__all__ = [
    "AuthError",
    "DeadJob",
    "Job",
    "Rejected",
    "SpindleError",
    "Stats",
    "Task",
    "Unavailable",
    "current_job",
]
