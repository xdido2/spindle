"""A real server for every test, and a proxy that loses replies."""

import os
import socket
import subprocess
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import suppress
from pathlib import Path

import pytest

REPO = Path(__file__).parents[3]


@pytest.fixture(scope="session")
def binary() -> Path:
    if path := os.environ.get("SPINDLE_BIN"):
        return Path(path)
    subprocess.run(["cargo", "build", "--quiet", "--locked"], cwd=REPO, check=True)
    return REPO / "target" / "debug" / "spindle"


class Server:
    """Its own folder and port. After crash() it can start again on the same journal and port."""

    def __init__(self, binary: Path, folder: Path, **env: str) -> None:
        self._binary = binary
        self._folder = folder
        self._env = env
        self.addr = "127.0.0.1:0"
        self.start()

    def start(self) -> None:
        self._process = subprocess.Popen(
            [self._binary],
            cwd=self._folder,
            env={"SPINDLE_ADDR": self.addr, **self._env},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert self._process.stderr
        for line in self._process.stderr:
            if line.startswith("listening on "):
                self.addr = line.split()[-1]
                break
        else:
            raise AssertionError("the server did not start")
        # somebody has to read the log, or the pipe gets full
        threading.Thread(target=self._process.stderr.read, daemon=True).start()

    def crash(self) -> None:
        self._process.kill()
        self._process.wait()


StartServer = Callable[..., Server]


@pytest.fixture
def start_server(binary: Path, tmp_path_factory: pytest.TempPathFactory) -> Iterator[StartServer]:
    servers: list[Server] = []

    def start(**env: str) -> Server:
        servers.append(Server(binary, tmp_path_factory.mktemp("server"), **env))
        return servers[-1]

    yield start
    for server in servers:
        server.crash()


@pytest.fixture
def server(start_server: StartServer) -> Server:
    return start_server()


class Proxy:
    """Stands before the server. Counts connections and commands, can lose replies."""

    def __init__(self, server_addr: str) -> None:
        host, port = server_addr.split(":")
        self._server = (host, int(port))
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.addr = f"127.0.0.1:{self._listener.getsockname()[1]}"
        self.commands: list[str] = []
        self.opened = 0
        self.most_at_once = 0
        self._now = 0
        self._lock = threading.Lock()
        self._to_lose: list[tuple[str, bool]] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def lose_reply(self, command: str, *, silent: bool = False) -> None:
        """The server runs the next such command, but the client gets a disconnect or silence."""
        self._to_lose.append((command, silent))

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._talk, args=(client,), daemon=True).start()

    def _talk(self, client: socket.socket) -> None:
        with self._lock:
            self.opened += 1
            self._now += 1
            self.most_at_once = max(self.most_at_once, self._now)
        try:
            with client, socket.create_connection(self._server) as server:
                waiting: deque[str] = deque()
                args = (server, client, waiting)
                threading.Thread(target=self._send_replies, args=args, daemon=True).start()
                for line in client.makefile("rb"):
                    waiting.append(line.split()[0].decode())
                    self.commands.append(waiting[-1])
                    server.sendall(line)
        except OSError:
            pass
        finally:
            with self._lock:
                self._now -= 1

    def _send_replies(
        self, server: socket.socket, client: socket.socket, waiting: deque[str]
    ) -> None:
        with suppress(OSError):
            for reply in server.makefile("rb"):
                name = waiting.popleft()
                rule = next((rule for rule in self._to_lose if rule[0] == name), None)
                if rule is None:
                    client.sendall(reply)
                    continue
                self._to_lose.remove(rule)
                if not rule[1]:
                    break
            client.shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        self._listener.close()


@pytest.fixture
def proxy(server: Server) -> Iterator[Proxy]:
    proxy = Proxy(server.addr)
    yield proxy
    proxy.close()


def wait_for(ready: Callable[[], object], seconds: float = 10) -> None:
    deadline = time.monotonic() + seconds
    while not ready():
        assert time.monotonic() < deadline, "waited too long"
        time.sleep(0.01)
