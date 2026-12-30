"""Client and worker for usual code, the worker runs jobs in threads."""

import os
import socket
import threading
import time
import weakref
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from queue import SimpleQueue
from typing import Any

from spindle._jobs import JobBook, encode_job, running
from spindle._protocol import (
    AuthError,
    Backoff,
    DeadJob,
    NoReply,
    Retry,
    Settings,
    SpindleError,
    Stats,
    check_hello,
    check_reply,
    is_last,
    parse_id,
    parse_job,
    parse_stats,
)
from spindle._sockets import is_fresh, tune
from spindle._worker import (
    TROUBLE,
    Confirm,
    Link,
    find_task,
    log_failed,
    run_task,
    stop_on_signals,
)


class _Connection:
    def __init__(self, settings: Settings, wait: float) -> None:
        self._socket = socket.create_connection((settings.host, settings.port), wait)
        try:
            tune(self._socket)
            check_hello(settings, self.ask(settings.hello, wait))
        except BaseException:
            self.close()
            raise

    def ask(self, line: str, wait: float) -> str:
        self._socket.settimeout(wait)
        self._socket.sendall(line.encode() + b"\n")
        parts = [self._socket.recv(65536)]
        while not is_last(parts[-1]):
            parts.append(self._socket.recv(65536))
        self._used_at = time.monotonic()
        return b"".join(parts)[:-1].decode(errors="replace")

    def is_fresh(self) -> bool:
        return is_fresh(self._socket, self._used_at)

    def close(self) -> None:
        self._socket.close()


class _Pool:
    """Connections that wait for the next command. Threads share them."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._free: deque[_Connection] = deque()
        self._places = threading.Semaphore(settings.connections)
        _pools.add(self)

    @contextmanager
    def connection(self, wait: float) -> Iterator[_Connection]:
        deadline = time.monotonic() + wait
        places = self._places
        if not places.acquire(timeout=wait):
            raise TimeoutError(f"all {self._settings.connections} connections are busy")
        try:
            # never zero, for a socket it means something else
            left = max(deadline - time.monotonic(), 0.001)
            connection = self._get_free() or _Connection(self._settings, left)
            try:
                yield connection
            except BaseException:
                # the reply can still come, and the next command would take it for its own
                connection.close()
                raise
            self._free.append(connection)
        finally:
            places.release()

    def _get_free(self) -> _Connection | None:
        while True:
            try:
                connection = self._free.pop()
            except IndexError:
                return None
            if connection.is_fresh():
                return connection
            connection.close()

    def close(self) -> None:
        while self._free:
            self._free.pop().close()

    def after_fork(self) -> None:
        # the parent still talks through these sockets, close() here does not touch it
        self.close()
        # some thread of the parent could hold a place, it does not exist here
        self._places = threading.Semaphore(self._settings.connections)


_pools: "weakref.WeakSet[_Pool]" = weakref.WeakSet()


def _after_fork() -> None:
    for pool in list(_pools):
        pool.after_fork()


if hasattr(os, "register_at_fork"):  # not on Windows
    os.register_at_fork(after_in_child=_after_fork)


class Spindle(JobBook[int]):
    """The queue. Safe to share between threads, one for the whole program is enough.

    ``addr`` and ``token`` come from SPINDLE_ADDR and SPINDLE_TOKEN (or SPINDLE_TOKEN_FILE) if
    they are not given. ``timeout`` is for one reply. A call is sent again for ``retry_for``
    seconds, so the longest one takes ``retry_for + timeout``. Nothing is sent before the first
    call.
    """

    _async_jobs = False

    def __init__(
        self,
        addr: str | None = None,
        token: str | None = None,
        *,
        timeout: float = 10,
        retry_for: float = 30,
        connections: int = 8,
    ) -> None:
        super().__init__()
        self._settings = Settings.read(
            addr, token, timeout=timeout, retry_for=retry_for, connections=connections
        )
        self._pool = _Pool(self._settings)

    def _attempt(self, line: str, wait: float | None = None) -> str:
        """Sends a command once. OSError: no answer, NoReply: and the command may be done.

        ``wait`` is only for a connection. A sent command always gets the whole timeout for its
        reply: a hurry here makes copies of jobs.
        """
        timeout = self._settings.timeout
        with self._pool.connection(timeout if wait is None else wait) as connection:
            try:
                reply = connection.ask(line, timeout)
            except OSError as error:
                raise NoReply(error) from error
        return check_reply(reply)

    def _ask(self, line: str) -> tuple[str, bool]:
        """Sends a command until it is answered. Also tells if a reply was lost before."""
        retry = Retry(self._settings.addr, self._settings.retry_for)
        while True:
            try:
                wait = min(self._settings.timeout, max(retry.left(), 0))
                return self._attempt(line, wait), retry.maybe_done
            except OSError as error:
                pause = retry.failed(error)
            time.sleep(pause)

    # ---------- commands ----------

    def _send(self, name: str, args: dict[str, Any]) -> int:
        # one text for all attempts, so copies have the same key
        reply, _ = self._ask(f"ADD {encode_job(name, args)}")
        return parse_id(reply)

    def ping(self) -> bool:
        """Is the server alive right now? One attempt, for health checks."""
        try:
            return self._attempt("PING") == "PONG"
        except OSError:
            return False

    def stats(self) -> Stats:
        return parse_stats(self._ask("STATS")[0])

    def dead(self) -> Iterator[DeadJob]:
        """Jobs set aside: they failed too many times. Oldest first."""
        last_id = 0
        while found := parse_job(self._ask(f"DEAD {last_id}")[0]):
            last_id = found[0]
            yield DeadJob(*found)

    def retry(self, job_id: int) -> int | None:
        """Puts a job set aside back in the queue. Gives its new id, or None: no such job."""
        reply, maybe_done = self._ask(f"RETRY {int(job_id)}")
        if reply != "NOT_FOUND":
            return parse_id(reply)
        if maybe_done:
            raise SpindleError(f"job {job_id} is probably back in the queue, but its id is lost")
        return None

    def drop(self, job_id: int) -> bool:
        """Deletes a job set aside. False if there is no such job."""
        reply, maybe_done = self._ask(f"DROP {int(job_id)}")
        return reply == "OK" or maybe_done

    def close(self) -> None:
        """Closes free connections. The next call opens a new one."""
        self._pool.close()

    # ---------- worker ----------

    def work(self, threads: int = 8, *, signals: bool = True) -> None:
        """Runs jobs until SIGTERM, Ctrl+C or stop(). Jobs already taken are finished first.

        ``signals=False`` leaves signals to your program.
        """
        if threads < 1:
            raise ValueError("threads must be 1 or more")
        with self._working(), stop_on_signals(self.stop) if signals else nullcontext():
            _Worker(self, threads).run()


class _Worker:
    def __init__(self, client: Spindle, threads: int) -> None:
        self._client = client
        self._inbox: SimpleQueue[tuple[int, int, str] | None] = SimpleQueue()
        self._free = threading.Semaphore(threads)
        # daemon: the second Ctrl+C must not wait for a long job
        self._threads = [
            threading.Thread(target=self._run_jobs, name=f"spindle-{n}", daemon=True)
            for n in range(1, threads + 1)
        ]
        self._fatal: BaseException | None = None

    def run(self) -> None:
        try:
            for thread in self._threads:
                thread.start()
            self._take_jobs()
        finally:
            for _ in self._threads:
                self._inbox.put(None)
        for thread in self._threads:
            thread.join()
        if self._fatal:
            raise self._fatal

    def _take_jobs(self) -> None:
        link = Link(self._client._settings.addr)
        idle = Backoff(0.05, 1)

        while not self._client._stopping:
            # first a free thread, then a job: its time goes from the moment of TAKE
            if not self._free.acquire(timeout=1):
                continue
            if self._client._stopping:  # it came while we waited for a thread
                return
            pause = 0.0
            taken = None
            try:
                taken = parse_job(self._client._attempt("TAKE"))
                link.works()
            except AuthError:
                raise
            except TROUBLE as error:
                pause = link.lost(error)

            if taken:
                self._inbox.put(taken)
                idle.reset()
                continue
            self._free.release()
            time.sleep(pause or idle.next())

    def _run_jobs(self) -> None:
        while taken := self._inbox.get():
            try:
                self._run(taken)
            except BaseException as error:  # not from the job itself: a wrong token or a bug here
                self._fatal = error
                self._client.stop()
            finally:
                self._free.release()

    def _run(self, taken: tuple[int, int, str]) -> None:
        started = time.monotonic()
        found = find_task(self._client._tasks, taken)
        if found is None:
            return
        task, job = found
        try:
            with running(job):
                run_task(task, job)
        except (Exception, SystemExit) as error:
            log_failed(job, error)
            return

        confirm = Confirm(job, started)
        while True:
            try:
                return confirm.answered(self._client._attempt(confirm.line))
            except AuthError:
                raise
            except TROUBLE as error:
                pause = confirm.failed(error, stopping=self._client._stopping)
            if pause is None:
                return
            time.sleep(pause)
