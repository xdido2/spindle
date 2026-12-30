"""What both workers share: which function to run, what to say in the log, when to stop."""

import inspect
import logging
import signal
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from types import FrameType
from typing import Any

from spindle._jobs import Job, Task, decode_job
from spindle._protocol import Backoff, SpindleError

log = logging.getLogger("spindle")

# after stop() a finished job has this many seconds to be confirmed
LAST_CONFIRM = 10


def find_task(
    tasks: Mapping[str, Task[..., Any, Any]], taken: tuple[int, int, str]
) -> tuple[Task[..., Any, Any], Job] | None:
    """None if nobody here can run it: the server gives the job again, then sets it aside."""
    job_id, try_no, text = taken
    try:
        job = decode_job(job_id, try_no, text)
    except ValueError as error:
        log.error("job %s (try %s) is not run: %s", job_id, try_no, error)
        return None

    task = tasks.get(job.name)
    if task is None:
        log.error("job %s (try %s) is not run: no function %r here", job_id, try_no, job.name)
        return None
    return task, job


def run_task(task: Task[..., Any, Any], job: Job) -> None:
    """Runs a usual function."""
    result = task.func(**job.args)
    # async def under a usual decorator: nobody would run it, but the job would look done
    if inspect.iscoroutine(result):
        result.close()
        raise TypeError(f"{job.name!r} gave a coroutine: some decorator hides that it is async")


def log_failed(job: Job, error: BaseException) -> None:
    log.error(
        "job %s %r (try %s) failed, it comes back after the timeout of the server",
        job.id,
        job.name,
        job.try_no,
        exc_info=error,
    )


class Link:
    """Says once that the server is gone and once that it is back."""

    def __init__(self, addr: str) -> None:
        self._addr = addr
        self._pauses = Backoff(0.1, 2)
        self._lost = False

    def lost(self, error: Exception) -> float:
        """Pause before the next attempt."""
        if not self._lost:
            log.warning("cannot take jobs from %s, trying again: %s", self._addr, error)
        self._lost = True
        return self._pauses.next()

    def works(self) -> None:
        if self._lost:
            log.warning("taking jobs from %s again", self._addr)
            self._pauses.reset()
        self._lost = False


class Confirm:
    """CONFIRM of a finished job. The work is done, so it is sent until the server answers."""

    def __init__(self, job: Job, started: float) -> None:
        self.line = f"CONFIRM {job.id} {job.try_no}"
        self._job = job
        self._spent = time.monotonic() - started
        self._pauses = Backoff(0.1, 2)
        self._failed = False
        self._give_up_at: float | None = None

    def failed(self, error: Exception, *, stopping: bool) -> float | None:
        """Pause before the next attempt, None to give up."""
        if not self._failed:
            log.warning("job %s is done but not confirmed, trying again: %s", self._job.id, error)
        self._failed = True

        if stopping:
            now = time.monotonic()
            self._give_up_at = self._give_up_at or now + LAST_CONFIRM
            if now >= self._give_up_at:
                log.error("job %s is done but not confirmed, it will run again", self._job.id)
                return None
        return self._pauses.next()

    def answered(self, reply: str) -> None:
        # after a lost reply NOT_FOUND means that the first CONFIRM worked
        if reply == "OK" or (reply == "NOT_FOUND" and self._failed):
            log.debug("job %s %r is done in %.1f s", self._job.id, self._job.name, self._spent)
        elif reply == "EXPIRED":
            log.warning(
                "job %s %r took %.1f s, too long for the server: it runs again or is set aside."
                " Raise SPINDLE_TIMEOUT_SECS",
                self._job.id,
                self._job.name,
                self._spent,
            )
        else:
            log.warning("job %s is done, but the server does not know it", self._job.id)


# what an attempt can end with, except AuthError: that one is for a person
TROUBLE = (OSError, SpindleError)


@contextmanager
def stop_on_signals(stop: Callable[[], None]) -> Iterator[None]:
    """SIGTERM and Ctrl+C finish the work, the second one kills as usual."""
    if threading.current_thread() is not threading.main_thread():
        yield  # Python gives signals only to the main thread
        return

    old: dict[int, Any] = {}

    def restore() -> None:
        while old:
            number, handler = old.popitem()
            # None: somebody set it not from Python
            signal.signal(number, signal.SIG_DFL if handler is None else handler)

    # only a flag inside: a lock or a log line here can meet itself and hang
    def on_signal(number: int, frame: FrameType | None) -> None:
        restore()
        stop()

    for number in (signal.SIGINT, signal.SIGTERM):
        # nohup and "&" in scripts ask to ignore it
        if signal.getsignal(number) != signal.SIG_IGN:
            old[number] = signal.signal(number, on_signal)
    try:
        yield
    finally:
        restore()
