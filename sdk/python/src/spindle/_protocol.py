"""What both clients share: errors, settings, replies, rules of sending again. No sockets here."""

import os
import random
import time
from dataclasses import dataclass, field
from pathlib import Path


class SpindleError(Exception):
    """Every error of this library."""


class Unavailable(SpindleError):
    """The server did not answer in time."""

    def __init__(self, message: str, *, maybe_done: bool) -> None:
        super().__init__(message)
        # the command was sent, but its reply never came
        self.maybe_done = maybe_done


class Rejected(SpindleError):
    """The server said no, for example its disk or the queue is full. Nothing is changed."""


class AuthError(SpindleError):
    """The token is wrong or missing."""


class NoReply(ConnectionError):
    """The command was sent and may be done, but its reply is lost. Never leaves the library."""

    def __init__(self, reason: Exception) -> None:
        super().__init__(str(reason) or type(reason).__name__)  # TimeoutError has no text


# ---------- settings ----------


@dataclass(frozen=True)
class Settings:
    host: str
    port: int
    token: str | None = field(repr=False)  # never goes to logs
    timeout: float  # wait for a connection and then for a reply
    retry_for: float  # no new attempts after this
    connections: int

    @classmethod
    def read(
        cls,
        addr: str | None,
        token: str | None,
        *,
        timeout: float,
        retry_for: float,
        connections: int,
    ) -> "Settings":
        host, port = _parse_addr(addr or os.environ.get("SPINDLE_ADDR") or "127.0.0.1:8084")
        if timeout <= 0:
            raise ValueError("timeout must be above zero")
        if retry_for <= 0:
            raise ValueError("retry_for must be above zero")
        if connections < 1:
            raise ValueError("connections must be 1 or more")
        token = _token_from_env() if token is None else _check_token("token", token)
        return cls(host, port, token, timeout, retry_for, connections)

    @property
    def addr(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def hello(self) -> str:
        """First command of a connection: shows that the server took us, before any real one."""
        return f"AUTH {self.token}" if self.token else "PING"


def _parse_addr(addr: str) -> tuple[str, int]:
    host, _, port = addr.strip().rpartition(":")
    host = host.removeprefix("[").removesuffix("]")  # [::1]:8084
    if not host or not port.isdecimal() or not 0 < int(port) < 65536:
        raise ValueError(f"address must be host:port, got {addr!r}")
    return host, int(port)


# same variables and same rules as in the server
def _token_from_env() -> str | None:
    token = os.environ.get("SPINDLE_TOKEN")
    path = os.environ.get("SPINDLE_TOKEN_FILE")
    if token is not None and path is not None:
        raise ValueError("SPINDLE_TOKEN: use it or SPINDLE_TOKEN_FILE, not both")
    if path is not None:
        return _check_token("SPINDLE_TOKEN_FILE", Path(path).read_text(encoding="utf-8"))
    return None if token is None else _check_token("SPINDLE_TOKEN", token)


def _check_token(name: str, token: str) -> str:
    token = token.strip()
    if not token:
        raise ValueError(f"{name}: token is empty")
    # a line break inside would be a second command
    if len(token.split()) != 1:
        raise ValueError(f"{name}: token must be one word")
    return token


# ---------- replies ----------


@dataclass(frozen=True)
class DeadJob:
    """A job set aside: all its tries are over."""

    id: int
    tries: int
    text: str = field(repr=False)  # can be private


@dataclass(frozen=True)
class Stats:
    waiting: int
    taken: int
    dead: int
    journal_bytes: int


def is_last(part: bytes) -> bool:
    """A reply can come in pieces, the last one ends with a line break."""
    if not part:
        raise ConnectionError("the server closed the connection")
    # one command, one reply: something after it means that we read a wrong one
    if b"\n" in part[:-1]:
        raise ConnectionError("unexpected data after the reply")
    return part.endswith(b"\n")


def check_hello(settings: Settings, reply: str) -> None:
    if reply == ("OK" if settings.token else "PONG"):
        return
    # comes instead of the answer and the connection is closed, there can be a place later
    if reply == "Err: too many clients":
        raise ConnectionError("too many clients on the server")
    if settings.token and reply.startswith("Err: "):
        raise AuthError(reply.removeprefix("Err: "))
    raise ConnectionError("this is not a spindle server")


def check_reply(reply: str) -> str:
    if reply.startswith("Err: say AUTH"):
        raise AuthError("the server needs a token")
    if reply.startswith("Err: "):
        raise Rejected(reply.removeprefix("Err: "))
    return reply


def parse_id(reply: str) -> int:
    match reply.split(" "):
        case ["OK", job_id] if job_id.isdecimal():
            return int(job_id)
    raise _unexpected(reply)


def parse_job(reply: str) -> tuple[int, int, str] | None:
    """Id, number of the try and text, or None if there is no job."""
    if reply == "EMPTY":
        return None
    match reply.split(" ", 3):
        case ["OK", job_id, tries, text] if job_id.isdecimal() and tries.isdecimal():
            return int(job_id), int(tries), text
    raise _unexpected(reply)


def parse_stats(reply: str) -> Stats:
    status, *pairs = reply.split(" ")
    try:
        if status != "OK":
            raise ValueError
        # new counters of a newer server are skipped
        counters = {name: int(value) for name, value in (pair.split("=") for pair in pairs)}
        return Stats(
            waiting=counters["waiting"],
            taken=counters["taken"],
            dead=counters["dead"],
            journal_bytes=counters["journal_bytes"],
        )
    except (ValueError, KeyError):
        raise _unexpected(reply) from None


def _unexpected(reply: str) -> SpindleError:
    # only the first word: the rest can be a private text
    return SpindleError(f"unexpected reply from the server: {reply.split(' ')[0][:20]!r}")


# ---------- sending again ----------


class Backoff:
    """Pauses that grow. A bit random, so many clients don't come back in the same moment."""

    def __init__(self, first: float, longest: float) -> None:
        self._first = first
        self._longest = longest
        self._now = first

    def next(self) -> float:
        pause = self._now * random.uniform(0.5, 1)
        self._now = min(self._now * 2, self._longest)
        return pause

    def reset(self) -> None:
        self._now = self._first


class Retry:
    """Attempts of one command, they all share one deadline."""

    def __init__(self, addr: str, retry_for: float) -> None:
        self._addr = addr
        self._started = time.monotonic()
        self._deadline = self._started + retry_for
        self._pauses = Backoff(0.05, 2)
        self.maybe_done = False  # some attempt was sent, but got no reply

    def left(self) -> float:
        return self._deadline - time.monotonic()

    def failed(self, error: OSError) -> float:
        """Pause before the next attempt. Raises Unavailable if there is no time for it."""
        self.maybe_done |= isinstance(error, NoReply)
        pause = self._pauses.next()
        if self.left() > pause:
            return pause

        spent = time.monotonic() - self._started
        message = f"no answer from {self._addr} in {spent:.1f} s: {error}"
        if self.maybe_done:
            message += " (the command may be done or not)"
        raise Unavailable(message, maybe_done=self.maybe_done) from error
