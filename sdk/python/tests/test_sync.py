"""Commands of the usual client."""

import json
import os
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress

import pytest
from conftest import Proxy, Server, StartServer

from spindle import AuthError, Rejected, Spindle, SpindleError, Stats, Unavailable
from spindle._jobs import decode_job


def take(queue: Spindle) -> tuple[int, int, str] | None:
    """What a worker sees. Ids, tries and texts, without running anything."""
    from spindle._protocol import parse_job

    return parse_job(queue._ask("TAKE")[0])


def test_add_and_stats(server: Server) -> None:
    queue = Spindle(server.addr)

    @queue.job
    def send(to: str) -> None: ...

    assert queue.ping()
    assert send.add(to="привет\nмир") == 1
    assert queue.add("other", n=1) == 2
    stats = queue.stats()
    assert (stats.waiting, stats.taken, stats.dead) == (2, 0, 0)

    taken = take(queue)
    assert taken
    job = decode_job(*taken)
    assert (job.id, job.try_no, job.name, job.args) == (1, 1, "send", {"to": "привет\nмир"})


def test_nothing_is_sent_before_the_first_call() -> None:
    queue = Spindle("127.0.0.1:1", retry_for=0.3)  # nobody listens there

    started = time.monotonic()
    assert not queue.ping()
    with pytest.raises(Unavailable, match=r"127\.0\.0\.1:1") as error:
        queue.add("send")
    assert not error.value.maybe_done
    assert time.monotonic() - started < 2


def test_token(start_server: StartServer) -> None:
    server = start_server(SPINDLE_TOKEN="right")
    assert Spindle(server.addr, "right").add("send") == 1

    for token, message in [("wrong", "wrong token"), (None, "needs a token")]:
        started = time.monotonic()
        with pytest.raises(AuthError, match=message):
            Spindle(server.addr, token).add("send")
        assert time.monotonic() - started < 2  # no use to try again

    with pytest.raises(AuthError, match="no token"):
        Spindle(start_server().addr, "extra").add("send")


def test_rejected_job_is_not_sent_again(start_server: StartServer) -> None:
    queue = Spindle(start_server(SPINDLE_MAX_JOBS="1", SPINDLE_MAX_LINE_BYTES="1024").addr)
    with pytest.raises(Rejected, match="longer than 1024"):
        queue.add("send", text="x" * 2000)
    queue.add("send")
    with pytest.raises(Rejected, match="queue is full"):
        queue.add("send")
    assert queue.stats().waiting == 1


def test_dead_jobs(start_server: StartServer) -> None:
    queue = Spindle(start_server(SPINDLE_MAX_TRIES="1", SPINDLE_TIMEOUT_SECS="1").addr)
    for n in range(3):
        queue.add("send", n=n)
        take(queue)
    assert list(queue.dead()) == []
    time.sleep(1.1)

    dead = list(queue.dead())
    assert [(job.id, job.tries, json.loads(job.text)["args"]) for job in dead] == [
        (n + 1, 1, {"n": n}) for n in range(3)
    ]
    assert queue.retry(1) == 4
    assert queue.retry(1) is None
    assert queue.drop(2) is True
    assert queue.drop(2) is False
    assert queue.stats() == Stats(1, 0, 1, queue.stats().journal_bytes)
    # the new copy is known by its key
    taken = take(queue)
    assert taken and json.loads(taken[2])["key"] == json.loads(dead[0].text)["key"]


def test_big_job(start_server: StartServer) -> None:
    queue = Spindle(start_server().addr)
    text = "ж" * 400_000
    queue.add("send", text=text)
    taken = take(queue)
    assert taken and decode_job(*taken).args == {"text": text}


# ---------- broken connections ----------


@pytest.mark.parametrize("silent", [False, True])
def test_lost_reply_to_add_gives_a_copy_with_the_same_key(proxy: Proxy, silent: bool) -> None:
    queue = Spindle(proxy.addr, timeout=0.3)
    proxy.lose_reply("ADD", silent=silent)

    assert queue.add("send") == 2
    first, second = take(queue), take(queue)
    assert first and second
    assert decode_job(*first).key == decode_job(*second).key is not None


def test_unavailable_tells_that_the_job_may_be_added(proxy: Proxy) -> None:
    queue = Spindle(proxy.addr, timeout=0.2, retry_for=0.2)
    proxy.lose_reply("ADD", silent=True)
    with pytest.raises(Unavailable, match="may be done or not") as error:
        queue.add("send", text="secret")
    assert error.value.maybe_done
    assert "secret" not in str(error.value)
    assert queue.stats().waiting == 1  # and the next command does not read the old reply


def test_lost_reply_to_drop_and_retry(start_server: StartServer) -> None:
    server = start_server(SPINDLE_MAX_TRIES="1", SPINDLE_TIMEOUT_SECS="1")
    proxy = Proxy(server.addr)
    queue = Spindle(proxy.addr)
    for _ in range(2):
        queue.add("send")
        take(queue)
    time.sleep(1.1)

    proxy.lose_reply("DROP")
    assert queue.drop(1) is True
    proxy.lose_reply("RETRY")
    with pytest.raises(SpindleError, match="probably back in the queue"):
        queue.retry(2)
    assert queue.stats().waiting == 1


def test_restart_of_the_server_is_not_seen(server: Server) -> None:
    queue = Spindle(server.addr)
    assert queue.add("send") == 1
    server.crash()
    server.start()
    assert queue.add("send") == 2

    server.crash()
    threading.Timer(0.5, server.start).start()
    assert queue.add("send") == 3  # waits until the server is up


def test_connection_closed_by_the_server_is_not_used(start_server: StartServer) -> None:
    server = start_server(SPINDLE_IDLE_SECS="1")
    proxy = Proxy(server.addr)
    queue = Spindle(proxy.addr)
    queue.add("send")
    time.sleep(1.5)
    queue.add("send")
    assert proxy.commands == ["PING", "ADD", "PING", "ADD"]

    time.sleep(1.5)
    _, lost = queue._ask("STATS")
    assert not lost  # the dead connection was seen before sending, not after


def test_server_full_of_clients(start_server: StartServer) -> None:
    server = start_server(SPINDLE_MAX_CLIENTS="2")
    queues = [Spindle(server.addr) for _ in range(6)]

    def add(queue: Spindle) -> int:
        job_id = queue.add("send")
        time.sleep(0.1)
        queue.close()  # gives the place to others
        return job_id

    with ThreadPoolExecutor(6) as pool:
        ids = list(pool.map(add, queues))
    assert sorted(ids) == [1, 2, 3, 4, 5, 6]


def test_threads_share_connections(proxy: Proxy) -> None:
    queue = Spindle(proxy.addr, connections=3)
    with ThreadPoolExecutor(20) as pool:
        ids = list(pool.map(lambda n: queue.add("send", n=n), range(60)))
    assert len(set(ids)) == 60
    assert proxy.most_at_once <= 3
    assert proxy.opened <= 3

    # every thread got the reply to its own command
    for _ in range(60):
        taken = take(queue)
        assert taken and ids[decode_job(*taken).args["n"]] == taken[0]


def test_not_a_spindle_server() -> None:
    with socket.create_server(("127.0.0.1", 0)) as listener:

        def answer() -> None:
            with suppress(OSError):
                while True:
                    client, _ = listener.accept()
                    with client:
                        client.recv(100)
                        client.sendall(b"HTTP/1.1 400 Bad Request\n")

        threading.Thread(target=answer, daemon=True).start()
        queue = Spindle(f"127.0.0.1:{listener.getsockname()[1]}", retry_for=0.05)
        with pytest.raises(Unavailable, match="not a spindle server"):
            queue.add("send")


@pytest.mark.skipif(sys.platform == "win32", reason="no fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_fork_does_not_share_connections(server: Server) -> None:
    queue = Spindle(server.addr)
    queue.add("parent")

    pipe_out, pipe_in = os.pipe()
    children = []
    for child in range(4):
        pid = os.fork()
        if pid == 0:
            try:
                for n in range(10):
                    os.write(
                        pipe_in, f"{child} {n} {queue.add('send', child=child, n=n)}\n".encode()
                    )
                os._exit(0)
            finally:
                os._exit(1)
        children.append(pid)
    assert queue.add("parent") > 1

    for pid in children:
        assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
    os.close(pipe_in)
    with os.fdopen(pipe_out) as lines:
        told = {tuple(map(int, line.split())) for line in lines}

    # everybody got replies to their own commands, not to the ones of a brother
    in_queue = set()
    while taken := take(queue):
        job = decode_job(*taken)
        if job.name == "send":
            in_queue.add((job.args["child"], job.args["n"], job.id))
    assert len(told) == 40
    assert told == in_queue
