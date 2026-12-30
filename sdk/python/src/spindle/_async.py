"""Client and worker for asyncio."""

import asyncio
import contextvars
import inspect
import socket
import time
from collections import deque
from collections.abc import AsyncIterator, Coroutine
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, nullcontext
from typing import Any

from spindle._jobs import Job, JobBook, Task, encode_job, running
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
from spindle._worker import TROUBLE, Confirm, Link, find_task, log_failed, run_task, stop_on_signals


class _Connection:
    def __init__(self, sock: socket.socket) -> None:
        self._socket = sock
        self._used_at = time.monotonic()

    @classmethod
    async def open(cls, settings: Settings) -> "_Connection":
        loop = asyncio.get_running_loop()
        found = await loop.getaddrinfo(settings.host, settings.port, type=socket.SOCK_STREAM)
        last_error = OSError(f"no address for {settings.host}")
        for family, kind, protocol, _, addr in found:
            sock = socket.socket(family, kind, protocol)
            try:
                sock.setblocking(False)
                await loop.sock_connect(sock, addr)
                tune(sock)
                connection = cls(sock)
                check_hello(settings, await connection.ask(settings.hello))
                return connection
            except OSError as error:
                sock.close()
                last_error = error
            except BaseException:
                sock.close()
                raise
        raise last_error

    async def ask(self, line: str) -> str:
        loop = asyncio.get_running_loop()
        await loop.sock_sendall(self._socket, line.encode() + b"\n")
        parts = [await loop.sock_recv(self._socket, 65536)]
        while not is_last(parts[-1]):
            parts.append(await loop.sock_recv(self._socket, 65536))
        self._used_at = time.monotonic()
        return b"".join(parts)[:-1].decode(errors="replace")

    def is_fresh(self) -> bool:
        return is_fresh(self._socket, self._used_at)

    def close(self) -> None:
        self._socket.close()


class _Pool:
    """Connections of one event loop."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._free: deque[_Connection] = deque()
        self._places = asyncio.Semaphore(settings.connections)

    @asynccontextmanager
    async def connection(self, wait: float) -> AsyncIterator[_Connection]:
        async with asyncio.timeout(wait):
            await self._places.acquire()
            try:
                connection = self._get_free() or await _Connection.open(self._settings)
            except BaseException:
                self._places.release()
                raise
        try:
            yield connection
        except BaseException:
            # the reply can still come, and the next command would take it for its own
            connection.close()
            raise
        else:
            self._free.append(connection)
        finally:
            self._places.release()

    def _get_free(self) -> _Connection | None:
        while self._free:
            connection = self._free.pop()
            if connection.is_fresh():
                return connection
            connection.close()
        return None

    def close(self) -> None:
        while self._free:
            self._free.pop().close()


class AsyncSpindle(JobBook[Coroutine[Any, Any, int]]):
    """The queue for asyncio. One for the whole program is enough.

    ``addr`` and ``token`` come from SPINDLE_ADDR and SPINDLE_TOKEN (or SPINDLE_TOKEN_FILE) if
    they are not given. ``timeout`` is for one reply. A call is sent again for ``retry_for``
    seconds, so the longest one takes ``retry_for + timeout``. Nothing is sent before the first
    call.
    """

    _async_jobs = True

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
        self._pools: dict[asyncio.AbstractEventLoop, _Pool] = {}

    def _pool(self) -> _Pool:
        # sockets wait inside their loop, so every asyncio.run() needs new ones
        loop = asyncio.get_running_loop()
        pool = self._pools.get(loop)
        if pool is None:
            for old in list(self._pools):
                if old.is_closed():
                    self._pools.pop(old).close()
            pool = self._pools[loop] = _Pool(self._settings)
        return pool

    async def _attempt(self, line: str, wait: float | None = None) -> str:
        """Sends a command once. OSError: no answer, NoReply: and the command may be done.

        ``wait`` is only for a connection. A sent command always gets the whole timeout for its
        reply: a hurry here makes copies of jobs.
        """
        timeout = self._settings.timeout
        async with self._pool().connection(timeout if wait is None else wait) as connection:
            try:
                async with asyncio.timeout(timeout):
                    reply = await connection.ask(line)
            except OSError as error:
                raise NoReply(error) from error
        return check_reply(reply)

    async def _ask(self, line: str) -> tuple[str, bool]:
        """Sends a command until it is answered. Also tells if a reply was lost before."""
        retry = Retry(self._settings.addr, self._settings.retry_for)
        while True:
            try:
                wait = min(self._settings.timeout, max(retry.left(), 0))
                return await self._attempt(line, wait), retry.maybe_done
            except OSError as error:
                pause = retry.failed(error)
            await asyncio.sleep(pause)

    # ---------- commands ----------

    async def _send(self, name: str, args: dict[str, Any]) -> int:
        # one text for all attempts, so copies have the same key
        reply, _ = await self._ask(f"ADD {encode_job(name, args)}")
        return parse_id(reply)

    async def ping(self) -> bool:
        """Is the server alive right now? One attempt, for health checks."""
        try:
            return await self._attempt("PING") == "PONG"
        except OSError:
            return False

    async def stats(self) -> Stats:
        return parse_stats((await self._ask("STATS"))[0])

    async def dead(self) -> AsyncIterator[DeadJob]:
        """Jobs set aside: they failed too many times. Oldest first."""
        last_id = 0
        while found := parse_job((await self._ask(f"DEAD {last_id}"))[0]):
            last_id = found[0]
            yield DeadJob(*found)

    async def retry(self, job_id: int) -> int | None:
        """Puts a job set aside back in the queue. Gives its new id, or None: no such job."""
        reply, maybe_done = await self._ask(f"RETRY {int(job_id)}")
        if reply != "NOT_FOUND":
            return parse_id(reply)
        if maybe_done:
            raise SpindleError(f"job {job_id} is probably back in the queue, but its id is lost")
        return None

    async def drop(self, job_id: int) -> bool:
        """Deletes a job set aside. False if there is no such job."""
        reply, maybe_done = await self._ask(f"DROP {int(job_id)}")
        return reply == "OK" or maybe_done

    async def close(self) -> None:
        """Closes free connections. The next call opens a new one."""
        self._pool().close()

    # ---------- worker ----------

    async def work(self, tasks: int = 100, *, signals: bool = True) -> None:
        """Runs jobs until SIGTERM, Ctrl+C or stop(). Jobs already taken are finished first.

        ``async def`` jobs run in this loop, usual ones in threads. ``signals=False`` leaves
        signals to your program, for example to uvicorn. Cancel it to stop without waiting:
        unfinished jobs come back after the timeout of the server.
        """
        if tasks < 1:
            raise ValueError("tasks must be 1 or more")
        with self._working(), stop_on_signals(self.stop) if signals else nullcontext():
            await _Worker(self, tasks).run()


class _Worker:
    def __init__(self, client: AsyncSpindle, tasks: int) -> None:
        self._client = client
        self._most = tasks
        self._running: set[asyncio.Task[None]] = set()
        # own threads: jobs must not block other users of the common ones, DNS is there too
        self._threads = ThreadPoolExecutor(tasks, thread_name_prefix="spindle")
        self._fatal: BaseException | None = None

    async def run(self) -> None:
        try:
            await self._take_jobs()
            while self._running:
                await asyncio.wait(self._running)
        finally:
            # not empty only if we are cancelled or the token is wrong
            for task in self._running:
                task.cancel()
            await asyncio.gather(*self._running, return_exceptions=True)
            self._threads.shutdown(wait=False)
        if self._fatal:
            raise self._fatal

    async def _take_jobs(self) -> None:
        link = Link(self._client._settings.addr)
        idle = Backoff(0.05, 1)

        while not self._client._stopping:
            # first a free place, then a job: its time goes from the moment of TAKE
            if len(self._running) >= self._most:
                await asyncio.wait(self._running, timeout=1, return_when=asyncio.FIRST_COMPLETED)
                continue
            pause = 0.0
            taken = None
            try:
                taken = parse_job(await self._client._attempt("TAKE"))
                link.works()
            except AuthError:
                raise
            except TROUBLE as error:
                pause = link.lost(error)

            if taken:
                task = asyncio.create_task(self._run(taken))
                self._running.add(task)
                task.add_done_callback(self._ended)
                idle.reset()
                continue
            await asyncio.sleep(pause or idle.next())

    def _ended(self, task: asyncio.Task[None]) -> None:
        self._running.discard(task)
        # not from the job itself: a wrong token or a bug here
        if not task.cancelled() and (error := task.exception()):
            self._fatal = error
            self._client.stop()

    async def _run(self, taken: tuple[int, int, str]) -> None:
        started = time.monotonic()
        found = find_task(self._client._tasks, taken)
        if found is None:
            return
        task, job = found
        if error := await self._call(task, job):
            log_failed(job, error)
            return

        confirm = Confirm(job, started)
        while True:
            try:
                return confirm.answered(await self._client._attempt(confirm.line))
            except AuthError:
                raise
            except TROUBLE as error:
                pause = confirm.failed(error, stopping=self._client._stopping)
            if pause is None:
                return
            await asyncio.sleep(pause)

    async def _call(self, task: Task[..., Any, Any], job: Job) -> BaseException | None:
        """Error of the job, if there was one."""
        with running(job):
            if not inspect.iscoroutinefunction(task.func):
                # the thread sees current_job() and other context of this task
                context = contextvars.copy_context()
                loop = asyncio.get_running_loop()
                return await loop.run_in_executor(self._threads, context.run, _call, task, job)
            try:
                await task.func(**job.args)
            except asyncio.CancelledError as error:
                me = asyncio.current_task()
                if me and me.cancelling():
                    raise  # it is for us
                return error  # the job cancelled something of its own
            except (Exception, SystemExit) as error:
                return error
        return None


def _call(task: Task[..., Any, Any], job: Job) -> BaseException | None:
    # returned, not raised: a future can't carry StopIteration and would hang
    try:
        run_task(task, job)
    except (Exception, SystemExit) as error:
        return error
    return None
