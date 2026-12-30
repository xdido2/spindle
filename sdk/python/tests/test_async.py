"""The same promises for asyncio, and what only asyncio can break."""

import asyncio
import contextvars
import os
import random
import signal
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from conftest import Proxy, Server, StartServer

from spindle import AsyncSpindle, AuthError, Job, Rejected, Unavailable, current_job
from spindle._jobs import decode_job
from spindle._protocol import parse_job


async def take(queue: AsyncSpindle) -> Job | None:
    taken = parse_job((await queue._ask("TAKE"))[0])
    return decode_job(*taken) if taken else None


async def wait_for(ready: Callable[[], Awaitable[object]], seconds: float = 10) -> None:
    async with asyncio.timeout(seconds):
        while not await ready():
            await asyncio.sleep(0.01)


async def is_empty(queue: AsyncSpindle) -> bool:
    stats = await queue.stats()
    return stats.waiting == stats.taken == stats.dead == 0


@asynccontextmanager
async def working(queue: AsyncSpindle, tasks: int = 10) -> AsyncIterator[None]:
    worker = asyncio.create_task(queue.work(tasks, signals=False))
    try:
        yield
    finally:
        queue.stop()
        await worker


# ---------- commands ----------


def test_commands(start_server: StartServer) -> None:
    server = start_server(
        SPINDLE_MAX_TRIES="1", SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_LINE_BYTES="1024"
    )
    queue = AsyncSpindle(server.addr)

    @queue.job
    async def send(to: str) -> str:
        return to

    async def main() -> None:
        assert await queue.ping()
        assert await send("a") == "a"
        assert await send.add(to="привет") == 1
        assert await queue.add("other", n=1) == 2
        with pytest.raises(Rejected, match="longer than 1024"):
            await send.add("x" * 2000)

        first = await take(queue)
        assert first and (first.id, first.name, first.args) == (1, "send", {"to": "привет"})
        await take(queue)
        await asyncio.sleep(1.1)
        assert [(job.id, job.tries) async for job in queue.dead()] == [(1, 1), (2, 1)]
        assert (await queue.retry(1), await queue.retry(1)) == (3, None)
        assert (await queue.drop(2), await queue.drop(2)) == (True, False)
        stats = await queue.stats()
        assert (stats.waiting, stats.taken, stats.dead) == (1, 0, 0)
        await queue.close()

    asyncio.run(main())


def test_errors(start_server: StartServer) -> None:
    async def main() -> None:
        nobody = AsyncSpindle("127.0.0.1:1", retry_for=0.3)
        assert not await nobody.ping()
        with pytest.raises(Unavailable) as error:
            await nobody.add("send")
        assert not error.value.maybe_done

        server = start_server(SPINDLE_TOKEN="right")
        assert await AsyncSpindle(server.addr, "right").add("send") == 1
        with pytest.raises(AuthError, match="wrong token"):
            await AsyncSpindle(server.addr, "wrong").add("send")
        with pytest.raises(AuthError):
            await AsyncSpindle(server.addr, "wrong").work(signals=False)

    asyncio.run(main())


@pytest.mark.parametrize("silent", [False, True])
def test_lost_reply_to_add_gives_a_copy_with_the_same_key(proxy: Proxy, silent: bool) -> None:
    async def main() -> None:
        queue = AsyncSpindle(proxy.addr, timeout=0.3)
        proxy.lose_reply("ADD", silent=silent)
        assert await queue.add("send") == 2
        first, second = await take(queue), await take(queue)
        assert first and second
        assert first.key == second.key is not None

    asyncio.run(main())


def test_restart_of_the_server_is_not_seen(server: Server) -> None:
    async def main() -> None:
        queue = AsyncSpindle(server.addr)
        assert await queue.add("send") == 1
        server.crash()
        threading.Timer(0.5, server.start).start()
        assert await queue.add("send") == 2

    asyncio.run(main())


def test_one_client_in_many_loops(server: Server) -> None:
    queue = AsyncSpindle(server.addr)  # usually it is global
    for n in range(5):
        assert asyncio.run(queue.add("send")) == n + 1
    assert len(queue._pools) == 1

    # and in two loops at the same time
    ids: list[int] = []

    async def add() -> None:
        for _ in range(10):
            ids.append(await queue.add("send"))

    threads = [threading.Thread(target=lambda: asyncio.run(add())) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(ids) == list(range(6, 36))


def test_thousand_calls_at_once_share_connections(proxy: Proxy) -> None:
    async def main() -> None:
        queue = AsyncSpindle(proxy.addr)
        ids = await asyncio.gather(*(queue.add("send", n=n) for n in range(1000)))
        assert sorted(ids) == list(range(1, 1001))
        assert proxy.most_at_once <= 8

    asyncio.run(main())


def test_cancelled_call_does_not_mix_replies(server: Server) -> None:
    async def main() -> None:
        queue = AsyncSpindle(server.addr, connections=3)
        ids: dict[int, int] = {}

        async def add(n: int) -> None:
            ids[n] = await queue.add("send", n=n)

        async def add_or_cancel(n: int) -> None:
            call = asyncio.create_task(add(n))
            if n % 2:
                await asyncio.sleep(random.uniform(0, 0.06))
                call.cancel()
            await asyncio.gather(call, return_exceptions=True)

        for start in range(0, 300, 10):
            await asyncio.gather(*(add_or_cancel(start + n) for n in range(10)))
        assert 150 <= len(ids) < 300  # some were cancelled, but nobody else suffered

        in_queue = {}
        while job := await take(queue):
            in_queue[job.args["n"]] = job.id
        for n, job_id in ids.items():
            assert in_queue[n] == job_id

    asyncio.run(main())


# ---------- worker ----------


def test_jobs_run_at_the_same_time(server: Server) -> None:
    queue = AsyncSpindle(server.addr)
    main_thread = threading.get_ident()
    where = []
    now, most = 0, 0

    @queue.job
    async def slow() -> None:
        nonlocal now, most
        now += 1
        most = max(most, now)
        await asyncio.sleep(0.3)
        now -= 1

    @queue.job
    def blocking() -> None:
        time.sleep(0.3)
        job = current_job()
        where.append((job and job.name, threading.get_ident() != main_thread))

    async def main() -> None:
        for _ in range(12):
            await slow.add()
        await blocking.add()
        await blocking.add()
        async with working(queue, tasks=6):
            await wait_for(lambda: is_empty(queue))

    asyncio.run(main())
    assert most == 6
    assert where == [("blocking", True)] * 2


def test_failed_jobs_do_not_stop_the_worker(
    start_server: StartServer, caplog: pytest.LogCaptureFixture
) -> None:
    server = start_server(SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_TRIES="1")
    queue = AsyncSpindle(server.addr)
    done = []

    @queue.job
    async def fail(how: str) -> None:
        if how == "exit":
            sys.exit(1)
        if how == "cancel":
            raise asyncio.CancelledError
        raise RuntimeError("bad luck")

    @queue.job
    def fail_in_thread(how: str) -> None:
        if how == "exit":
            sys.exit(1)
        next(iter([]))  # StopIteration can hang a future

    @queue.job
    def hidden() -> object:
        return fail.func("a usual decorator over async def")

    @queue.job
    async def good() -> None:
        done.append(current_job())

    async def main() -> None:
        for how in ("exit", "cancel", "error"):
            await fail.add(how)
            await fail_in_thread.add(how)
        await hidden.add()
        await good.add()
        async with working(queue, tasks=2):
            await wait_for(lambda: is_dead(7))

    async def is_dead(count: int) -> bool:
        return (await queue.stats()).dead == count

    asyncio.run(main())
    assert len(done) == 1 and done[0] and done[0].id == 8
    assert "bad luck" in caplog.text
    assert "TypeError: 'hidden' gave a coroutine" in caplog.text


def test_worker_survives_restarts_and_lost_confirms(start_server: StartServer) -> None:
    # a crash can lose a reply to TAKE too, that job comes back only after the timeout
    server = start_server(SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_TRIES="100")
    proxy = Proxy(server.addr)
    queue = AsyncSpindle(proxy.addr)
    done = []

    @queue.job
    async def send(n: int) -> None:
        done.append(n)
        await asyncio.sleep(0.3)

    async def main() -> None:
        proxy.lose_reply("CONFIRM")
        async with working(queue):
            for n in range(6):
                await send.add(n)
                if n % 3 == 1:
                    server.crash()
                    await asyncio.sleep(0.2)
                    server.start()
            await wait_for(lambda: is_empty(queue))

    asyncio.run(main())
    assert set(done) == set(range(6))


def test_cancelled_worker_stops_at_once(server: Server) -> None:
    queue = AsyncSpindle(server.addr)
    marker = contextvars.ContextVar("marker", default="")

    @queue.job
    async def forever() -> None:
        marker.set("job")
        await asyncio.sleep(3600)

    async def main() -> None:
        await forever.add()
        worker = asyncio.create_task(queue.work(signals=False))
        await wait_for(lambda: is_taken())
        worker.cancel()
        started = time.monotonic()
        with pytest.raises(asyncio.CancelledError):
            await worker
        assert time.monotonic() - started < 1
        assert (await queue.stats()).taken == 1  # it comes back after the timeout
        assert len(asyncio.all_tasks()) == 1
        assert marker.get() == ""

    async def is_taken() -> bool:
        return (await queue.stats()).taken == 1

    asyncio.run(main())


PROGRAM = """
import asyncio, signal
from spindle import AsyncSpindle

# a program started with "&" ignores Ctrl+C, and tests can run like that
signal.signal(signal.SIGINT, signal.default_int_handler)
queue = AsyncSpindle()

@queue.job
async def slow(seconds):
    print("started", flush=True)
    await asyncio.sleep(seconds)
    print("finished", flush=True)

asyncio.run(queue.work())
print("bye", flush=True)
"""


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
@pytest.mark.parametrize("twice", [False, True])
def test_signals(server: Server, tmp_path: Path, number: int, twice: bool) -> None:
    queue = AsyncSpindle(server.addr)
    asyncio.run(queue.add("slow", seconds=60 if twice else 1))
    path = tmp_path / "worker.py"
    path.write_text(PROGRAM)
    program = subprocess.Popen(
        [sys.executable, path],
        env={**os.environ, "SPINDLE_ADDR": server.addr},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert program.stdout and program.stdout.readline() == "started\n"
    program.send_signal(number)
    if twice:
        time.sleep(1.2)
        assert program.poll() is None
        program.send_signal(number)

    out, errors = program.communicate(timeout=10)
    stats = asyncio.run(queue.stats())
    if twice:
        assert program.returncode != 0
        assert (out, stats.taken) == ("", 1)
    else:
        assert out == "finished\nbye\n", errors
        assert (program.returncode, stats.taken) == (0, 0)
