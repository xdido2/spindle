"""The worker on threads."""

import logging
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from conftest import Proxy, Server, StartServer, wait_for

from spindle import AuthError, Job, Spindle, current_job


@contextmanager
def working(queue: Spindle, threads: int = 4) -> Iterator[None]:
    thread = threading.Thread(target=queue.work, args=(threads,))
    thread.start()
    try:
        yield
    finally:
        queue.stop()
        thread.join()


def is_empty(queue: Spindle) -> bool:
    stats = queue.stats()
    return stats.waiting == stats.taken == stats.dead == 0


def test_jobs_are_run_and_confirmed(server: Server) -> None:
    queue = Spindle(server.addr)
    done = []

    @queue.job
    def square(n: int, power: int = 2) -> None:
        done.append(n**power)

    @queue.job(name="hello")
    def say_hello(name: str) -> None:
        done.append(name)

    for n in range(20):
        square.add(n)
    say_hello.add(name="Ali")
    with working(queue):
        wait_for(lambda: is_empty(queue))
    assert sorted(done, key=str) == sorted([*(n * n for n in range(20)), "Ali"], key=str)


def test_jobs_run_at_the_same_time_but_not_more_than_threads(server: Server) -> None:
    queue = Spindle(server.addr)
    lock = threading.Lock()
    now, most = 0, 0

    @queue.job
    def slow() -> None:
        nonlocal now, most
        with lock:
            now += 1
            most = max(most, now)
        time.sleep(0.2)
        with lock:
            now -= 1

    for _ in range(9):
        slow.add()
    with working(queue, threads=3):
        wait_for(lambda: most == 3)
        assert queue.stats().taken <= 3  # nobody waits with a running clock
        wait_for(lambda: is_empty(queue))
    assert most == 3


def test_failed_job_comes_back_with_the_same_key(
    start_server: StartServer, caplog: pytest.LogCaptureFixture
) -> None:
    queue = Spindle(start_server(SPINDLE_TIMEOUT_SECS="1").addr)
    seen: list[Job | None] = []

    @queue.job
    def flaky(text: str) -> None:
        seen.append(current_job())
        if len(seen) == 1:
            raise RuntimeError("bad luck")
        if len(seen) == 2:
            sys.exit("a job must not stop the worker")

    flaky.add("secret")
    with working(queue, threads=1):
        wait_for(lambda: is_empty(queue))

    assert [job and (job.id, job.try_no) for job in seen] == [(1, 1), (1, 2), (1, 3)]
    assert len({job.key for job in seen if job}) == 1
    assert current_job() is None
    assert "bad luck" in caplog.text
    assert "secret" not in caplog.text


def test_unknown_and_foreign_jobs_are_set_aside(
    start_server: StartServer, caplog: pytest.LogCaptureFixture
) -> None:
    queue = Spindle(start_server(SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_TRIES="1").addr)
    done = []

    @queue.job
    def known(n: int) -> None:
        done.append(n)

    queue.add("unknown")
    queue._ask("ADD secret text, not JSON")
    queue.add("known", wrong_name=1)
    known.add(n=1)
    with working(queue, threads=1):
        wait_for(lambda: queue.stats().dead == 3)
    assert done == [1]
    assert "no function 'unknown' here" in caplog.text
    assert "not JSON" in caplog.text
    assert "secret" not in caplog.text


def test_hidden_coroutine_is_not_a_finished_job(
    start_server: StartServer, caplog: pytest.LogCaptureFixture
) -> None:
    queue = Spindle(start_server(SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_TRIES="1").addr)

    async def real() -> None: ...

    @queue.job
    def decorated() -> object:
        return real()

    decorated.add()
    with working(queue):
        wait_for(lambda: queue.stats().dead == 1)
    assert "TypeError: 'decorated' gave a coroutine" in caplog.text


def test_lost_reply_to_confirm(proxy: Proxy, caplog: pytest.LogCaptureFixture) -> None:
    queue = Spindle(proxy.addr)
    done = []

    @queue.job
    def send(n: int) -> None:
        done.append(n)

    proxy.lose_reply("CONFIRM")
    send.add(1)
    with working(queue):
        wait_for(lambda: proxy.commands.count("CONFIRM") == 2)
        wait_for(lambda: is_empty(queue))
    assert done == [1]
    assert "does not know it" not in caplog.text


def test_slow_job_is_named_in_the_log(
    start_server: StartServer, caplog: pytest.LogCaptureFixture
) -> None:
    queue = Spindle(start_server(SPINDLE_TIMEOUT_SECS="1", SPINDLE_MAX_TRIES="1").addr)

    @queue.job
    def slow() -> None:
        time.sleep(1.3)

    slow.add()
    with working(queue):
        wait_for(lambda: "SPINDLE_TIMEOUT_SECS" in caplog.text)
    assert "too long for the server" in caplog.text


def test_worker_survives_restarts_of_the_server(
    server: Server, caplog: pytest.LogCaptureFixture
) -> None:
    queue = Spindle(server.addr)
    done = []
    started = threading.Event()

    @queue.job
    def send(n: int, seconds: float = 0) -> None:
        started.set()
        time.sleep(seconds)
        done.append(n)

    send.add(0, seconds=0.5)
    with working(queue, threads=1):
        started.wait()
        server.crash()  # in the middle of a job, it must be confirmed to the new server
        time.sleep(1)
        server.start()
        send.add(1)
        wait_for(lambda: is_empty(queue))
    assert done == [0, 1]
    assert caplog.text.count("is done but not confirmed, trying again") == 1


def test_loss_and_return_are_logged_once(server: Server, caplog: pytest.LogCaptureFixture) -> None:
    queue = Spindle(server.addr)
    with working(queue):
        server.crash()
        time.sleep(1.5)
        server.start()
        wait_for(lambda: "again" in caplog.messages[-1] and len(caplog.messages) == 2)
    assert "cannot take jobs" in caplog.messages[0]
    assert "taking jobs" in caplog.messages[1]


def test_wrong_token_ends_the_worker(start_server: StartServer) -> None:
    queue = Spindle(start_server(SPINDLE_TOKEN="right").addr, "wrong")
    with pytest.raises(AuthError):
        queue.work()


def test_stop_before_work_and_work_again(server: Server) -> None:
    queue = Spindle(server.addr)
    done = []

    @queue.job
    def send() -> None:
        done.append(1)

    send.add()
    queue.stop()
    queue.work()
    assert done == []

    with working(queue):
        wait_for(lambda: is_empty(queue))
        with pytest.raises(RuntimeError, match="already runs"):
            queue.work()
    assert done == [1]
    assert not [thread for thread in threading.enumerate() if "spindle" in thread.name]


# ---------- signals, only a separate program can show them ----------

PROGRAM = """
import logging, signal, time
from spindle import Spindle

# a program started with "&" ignores Ctrl+C, and tests can run like that
signal.signal(signal.SIGINT, signal.default_int_handler)
logging.basicConfig(level=logging.INFO)
queue = Spindle()

@queue.job
def slow(seconds):
    print("started", flush=True)
    time.sleep(seconds)
    print("finished", flush=True)

queue.work(threads=2)
print("bye", flush=True)
"""


def start_program(server: Server, folder: Path) -> "subprocess.Popen[str]":
    path = folder / "worker.py"
    path.write_text(PROGRAM)
    return subprocess.Popen(
        [sys.executable, path],
        env={**os.environ, "SPINDLE_ADDR": server.addr},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_signal_lets_the_job_finish(server: Server, tmp_path: Path, number: int) -> None:
    queue = Spindle(server.addr)
    queue.add("slow", seconds=1)
    program = start_program(server, tmp_path)
    assert program.stdout and program.stdout.readline() == "started\n"
    queue.add("slow", seconds=1)
    assert program.stdout.readline() == "started\n"
    program.send_signal(number)
    queue.add("slow", seconds=1)  # too late for this worker

    out, errors = program.communicate(timeout=10)
    assert out == "finished\nfinished\nbye\n", errors
    assert program.returncode == 0
    stats = queue.stats()
    assert (stats.waiting, stats.taken) == (1, 0)


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_second_signal_does_not_wait(server: Server, tmp_path: Path, number: int) -> None:
    queue = Spindle(server.addr)
    queue.add("slow", seconds=60)
    program = start_program(server, tmp_path)
    assert program.stdout and program.stdout.readline() == "started\n"
    program.send_signal(number)
    time.sleep(1.5)
    assert program.poll() is None
    program.send_signal(number)
    program.communicate(timeout=5)
    assert program.returncode != 0
    assert queue.stats().taken == 1


def test_log_is_quiet_when_all_is_well(server: Server, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    queue = Spindle(server.addr)

    @queue.job
    def send() -> None: ...

    send.add()
    with working(queue):
        wait_for(lambda: is_empty(queue))
    assert caplog.text == ""
