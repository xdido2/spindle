from collections.abc import Callable
from typing import Any

import pytest

from spindle import current_job
from spindle._jobs import JobBook, decode_job, encode_job


class Book(JobBook[int]):
    """A client without a server: remembers what it was asked to send."""

    _async_jobs = False

    def __init__(self) -> None:
        super().__init__()
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def _send(self, name: str, args: dict[str, Any]) -> int:
        self.sent.append((name, args))
        return len(self.sent)


# ---------- text of a job ----------


def test_job_survives_the_trip() -> None:
    args = {"text": "привет\nмир \u2028 😀", "n": 1.5, "list": [1, None, True]}
    text = encode_job("send", args)

    assert "\n" not in text  # one job is one line
    assert "привет" in text  # not \u043f..., that is 3 times longer
    job = decode_job(7, 2, text)
    assert (job.id, job.try_no, job.name, job.args) == (7, 2, "send", args)


def test_half_of_a_surrogate_pair_can_be_sent() -> None:
    text = encode_job("send", {"text": "\ud800"})
    text.encode()
    assert decode_job(1, 1, text).args == {"text": "\ud800"}


def test_every_job_has_its_own_key() -> None:
    keys = {decode_job(1, 1, encode_job("send", {})).key for _ in range(100)}
    assert len(keys) == 100


@pytest.mark.parametrize("value", [object(), float("nan"), {1, 2}])
def test_what_is_not_json_fails_at_once(value: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        encode_job("send", {"value": value})


def test_job_from_another_language_can_have_no_key() -> None:
    assert decode_job(1, 1, '{"job": "send", "args": {}}').key is None


@pytest.mark.parametrize(
    "text",
    [
        "secret report",
        '"secret"',
        "[]",
        '{"job": "send", "args": ["secret"]}',
        '{"job": 5, "args": {}}',
        '{"args": {}}',
        '{"secret',
        "[" * 100_000,
    ],
)
def test_foreign_text_is_an_error_that_does_not_show_it(text: str) -> None:
    with pytest.raises(ValueError) as error:
        decode_job(1, 1, text)
    assert "secret" not in str(error.value)


def test_repr_of_a_job_has_no_args() -> None:
    assert "secret" not in repr(decode_job(1, 1, encode_job("send", {"text": "secret"})))


# ---------- functions ----------


def test_function_becomes_a_job_and_still_works() -> None:
    book = Book()

    @book.job
    def send(to: str, text: str = "hi", *, copy: bool = False) -> str:
        """Sends."""
        return f"{to} {text} {copy}"

    assert send("a") == "a hi False"
    assert send.add("a", copy=True) == 1
    assert send.add(to="b", text="yo") == 2
    assert book.sent == [("send", {"to": "a", "copy": True}), ("send", {"to": "b", "text": "yo"})]
    assert (send.name, send.__doc__) == ("send", "Sends.")


def test_wrong_arguments_fail_before_sending() -> None:
    book = Book()

    @book.job
    def send(to: str) -> None: ...

    bad: Callable[..., int] = send.add
    for args, kwargs in [((), {}), (("a", "b"), {}), (("a",), {"typo": 1})]:
        with pytest.raises(TypeError):
            bad(*args, **kwargs)
    assert book.sent == []


def test_job_can_be_added_by_name() -> None:
    book = Book()
    book.add("other_service", name="any", self=1)
    assert book.sent == [("other_service", {"name": "any", "self": 1})]


def test_names_are_unique() -> None:
    book = Book()

    @book.job
    def send() -> None: ...

    def other() -> None: ...

    @book.job(name="email")
    def send_email() -> None: ...

    assert send_email.name == "email"
    with pytest.raises(ValueError, match="already exists"):
        book.job(name="send")(other)
    book.job(send.func)  # same function loaded again


def test_functions_that_cannot_be_jobs() -> None:
    book = Book()

    def many(*items: int) -> None: ...
    def options(**items: int) -> None: ...
    def no_name(item: int, /) -> None: ...
    async def later() -> None: ...

    for func in (many, options, no_name):
        with pytest.raises(TypeError, match="no fixed name"):
            book.job(func)
    with pytest.raises(TypeError, match="AsyncSpindle"):
        book.job(later)


def test_no_current_job_outside_a_worker() -> None:
    assert current_job() is None
