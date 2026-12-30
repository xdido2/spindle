from pathlib import Path

import pytest

from spindle import AuthError, Rejected, SpindleError, Stats, Unavailable
from spindle._protocol import (
    Backoff,
    NoReply,
    Retry,
    Settings,
    check_hello,
    check_reply,
    is_last,
    parse_id,
    parse_job,
    parse_stats,
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("SPINDLE_ADDR", "SPINDLE_TOKEN", "SPINDLE_TOKEN_FILE"):
        monkeypatch.delenv(name, raising=False)


def settings(
    addr: str | None = None, token: str | None = None, timeout: float = 1, connections: int = 1
) -> Settings:
    return Settings.read(addr, token, timeout=timeout, retry_for=1, connections=connections)


# ---------- settings ----------


def test_defaults_are_the_same_as_in_the_server() -> None:
    read = settings()
    assert (read.host, read.port, read.token) == ("127.0.0.1", 8084, None)
    assert read.hello == "PING"


def test_env_is_used_and_arguments_win(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPINDLE_ADDR", "queue:9000")
    monkeypatch.setenv("SPINDLE_TOKEN", " from-env ")
    assert settings().addr == "queue:9000"
    assert settings().hello == "AUTH from-env"

    read = settings("other:1", "mine")
    assert (read.addr, read.token) == ("other:1", "mine")


def test_token_comes_from_a_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = tmp_path / "token"
    path.write_text("from-file\n")
    monkeypatch.setenv("SPINDLE_TOKEN_FILE", str(path))
    assert settings().token == "from-file"

    monkeypatch.setenv("SPINDLE_TOKEN", "too")
    with pytest.raises(ValueError, match="not both"):
        settings()


@pytest.mark.parametrize("addr", ["localhost", ":8084", "a:", "a:x", "a:0", "a:65536", "a:-1"])
def test_bad_address(addr: str) -> None:
    with pytest.raises(ValueError, match="host:port"):
        settings(addr)


def test_ipv6_address() -> None:
    assert settings("[::1]:8084").host == "::1"


# "x\nDROP 1" would be a second command
@pytest.mark.parametrize("token", ["", "  ", "two words", "x\nDROP 1"])
def test_bad_token(token: str) -> None:
    with pytest.raises(ValueError, match="token"):
        settings(token=token)


def test_bad_numbers() -> None:
    with pytest.raises(ValueError, match="timeout"):
        settings(timeout=0)
    with pytest.raises(ValueError, match="connections"):
        settings(connections=0)


def test_token_is_not_in_repr() -> None:
    assert "secret" not in repr(settings(token="secret"))


# ---------- replies ----------


def test_hello() -> None:
    check_hello(settings(), "PONG")
    check_hello(settings(token="t"), "OK")
    with pytest.raises(AuthError, match="wrong token"):
        check_hello(settings(token="t"), "Err: wrong token")
    # these can pass later, so they are errors of the connection
    for read in (settings(), settings(token="t")):
        with pytest.raises(ConnectionError, match="too many clients"):
            check_hello(read, "Err: too many clients")
        with pytest.raises(ConnectionError, match="not a spindle server"):
            check_hello(read, "HTTP/1.1 400 Bad Request")


def test_errors_of_the_server() -> None:
    assert check_reply("OK 1") == "OK 1"
    with pytest.raises(Rejected, match="queue is full"):
        check_reply("Err: job was not saved: queue is full")
    with pytest.raises(AuthError):
        check_reply("Err: say AUTH <token> first")


def test_replies_are_parsed() -> None:
    assert parse_id("OK 18446744073709551615") == 2**64 - 1
    assert parse_job("EMPTY") is None
    assert parse_job("OK 7 2 two  spaces ") == (7, 2, "two  spaces ")
    assert parse_stats("OK waiting=2 taken=1 dead=0 journal_bytes=310 new=5") == Stats(2, 1, 0, 310)


def test_unexpected_reply_does_not_show_the_text() -> None:
    for parse in (parse_id, parse_job, parse_stats):
        with pytest.raises(SpindleError) as error:
            parse("OK x secret")
        assert "secret" not in str(error.value)


def test_reply_in_pieces() -> None:
    assert not is_last(b"OK 1 1 he")
    assert is_last(b"llo\n")
    with pytest.raises(ConnectionError, match="closed"):
        is_last(b"")
    with pytest.raises(ConnectionError, match="unexpected data"):
        is_last(b"OK 1\nOK 2\n")


# ---------- sending again ----------


def test_pauses_grow_to_the_longest_and_start_again() -> None:
    backoff = Backoff(1, 4)
    pauses = [backoff.next() for _ in range(5)]
    for pause, most in zip(pauses, [1, 2, 4, 4, 4], strict=True):
        assert most / 2 <= pause <= most
    backoff.reset()
    assert backoff.next() <= 1


def test_retry_gives_up_and_remembers_a_sent_attempt() -> None:
    retry = Retry("queue:1", 60)
    assert retry.failed(ConnectionError("refused")) < 1
    assert not retry.maybe_done
    retry.failed(NoReply(TimeoutError()))
    assert retry.maybe_done

    late = Retry("queue:1", 0)
    with pytest.raises(Unavailable, match=r"queue:1.*refused") as error:
        late.failed(ConnectionError("refused"))
    assert not error.value.maybe_done
    with pytest.raises(Unavailable, match=r"TimeoutError.*may be done or not") as error:
        late.failed(NoReply(TimeoutError()))
    assert error.value.maybe_done
