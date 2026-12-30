"""The server gets kill -9 again and again while clients add and workers work.

Every job with an id must be done, and nothing may pile up in the client.
Longer: SPINDLE_CRASH_ROUNDS=20 pytest tests/test_crash.py
"""

import asyncio
import os
import random
import threading
import time
from collections import Counter

import pytest
from conftest import Server, StartServer, wait_for

from spindle import AsyncSpindle, Spindle

ROUNDS = int(os.environ.get("SPINDLE_CRASH_ROUNDS", "4"))
# a reply lost in a crash costs a try, so there must be enough of them
RULES = {"SPINDLE_TIMEOUT_SECS": "2", "SPINDLE_MAX_TRIES": "1000"}


def open_files() -> int:
    return len(os.listdir("/dev/fd"))


def crash_many_times(server: Server) -> None:
    for _ in range(ROUNDS):
        time.sleep(random.uniform(1, 3))
        server.crash()
        time.sleep(random.uniform(0, 1))
        server.start()


def check(added: list[int], done: Counter[int], files_before: int) -> None:
    print(f"{ROUNDS} crashes, {len(added)} added, {done.total() - len(done)} done twice")
    assert len(added) > ROUNDS * 20
    assert not set(added) - set(done), "added with OK and never done"
    assert open_files() <= files_before + 10


@pytest.mark.skipif(not os.path.exists("/dev/fd"), reason="no list of open files")
def test_threads(start_server: StartServer) -> None:
    server = start_server(**RULES)
    queue = Spindle(server.addr)
    done: Counter[int] = Counter()
    added: list[int] = []
    over = threading.Event()

    @queue.job
    def work(n: int) -> None:
        time.sleep(random.uniform(0, 0.05))
        done[n] += 1

    def add(client: int) -> None:
        n = client
        while not over.is_set():
            work.add(n)
            added.append(n)
            n += 4
            time.sleep(0.02)

    adders = [threading.Thread(target=add, args=(client,)) for client in range(4)]
    worker = threading.Thread(target=queue.work, args=(8,))
    files, threads = open_files(), threading.active_count()
    for thread in (*adders, worker):
        thread.start()
    crash_many_times(server)
    over.set()
    for thread in adders:
        thread.join()

    wait_for(lambda: (stats := queue.stats()).waiting == stats.taken == 0, seconds=50)
    queue.stop()
    worker.join()
    queue.close()
    check(added, done, files)
    assert threading.active_count() <= threads + 2  # these read the log of the server


@pytest.mark.skipif(not os.path.exists("/dev/fd"), reason="no list of open files")
def test_asyncio(start_server: StartServer) -> None:
    server = start_server(**RULES)
    queue = AsyncSpindle(server.addr)
    done: Counter[int] = Counter()
    added: list[int] = []
    over = asyncio.Event()

    @queue.job
    async def work(n: int) -> None:
        await asyncio.sleep(random.uniform(0, 0.05))
        done[n] += 1

    async def add(client: int) -> None:
        n = client
        while not over.is_set():
            await work.add(n)
            added.append(n)
            n += 4
            await asyncio.sleep(0.02)

    async def main() -> None:
        worker = asyncio.create_task(queue.work(20, signals=False))
        adders = [asyncio.create_task(add(client)) for client in range(4)]
        await asyncio.to_thread(crash_many_times, server)
        over.set()
        await asyncio.gather(*adders)

        async with asyncio.timeout(50):
            while (stats := await queue.stats()).waiting or stats.taken:
                await asyncio.sleep(0.05)
        queue.stop()
        await worker
        await queue.close()
        assert len(asyncio.all_tasks()) == 1

    files = open_files()
    asyncio.run(main())
    check(added, done, files)
