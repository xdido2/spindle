"""Functions that are jobs, and how a job looks in the queue."""

import functools
import inspect
import json
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, ClassVar, Generic, ParamSpec, TypeVar, overload

P = ParamSpec("P")
R = TypeVar("R")
Sent = TypeVar("Sent")  # what add() gives: an id, or a coroutine with it


@dataclass(frozen=True)
class Job:
    id: int
    try_no: int
    name: str
    # same for every copy of the job: after a new try, a lost reply or RETRY
    key: str | None
    args: dict[str, Any] = field(repr=False)  # can be private


_current: ContextVar[Job | None] = ContextVar("spindle_job", default=None)


def current_job() -> Job | None:
    """The job that runs now. None if the function is called directly, not by a worker."""
    return _current.get()


@contextmanager
def running(job: Job) -> Iterator[None]:
    token = _current.set(job)
    try:
        yield
    finally:
        _current.reset(token)


# ---------- text of a job ----------


def encode_job(name: str, args: dict[str, Any]) -> str:
    job = {"job": name, "key": uuid.uuid4().hex, "args": args}
    text = _dumps(job, ensure_ascii=False)
    try:
        text.encode()
    except UnicodeEncodeError:  # half of a surrogate pair, only \uXXXX can carry it
        text = _dumps(job, ensure_ascii=True)
    return text


def _dumps(job: dict[str, Any], *, ensure_ascii: bool) -> str:
    # NaN is not JSON, other languages can't read it
    return json.dumps(job, ensure_ascii=ensure_ascii, allow_nan=False, separators=(",", ":"))


def decode_job(job_id: int, try_no: int, text: str) -> Job:
    """Anybody can write to the queue, so nothing here is trusted. ValueError if it is not a job."""
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        raise ValueError("not JSON") from None  # the original error holds the text

    match data:
        case {"job": str(name), "args": dict(args)}:
            key = data.get("key")
            return Job(job_id, try_no, name, key if isinstance(key, str) else None, args)
    raise ValueError('expected {"job": "<name>", "args": {...}}')


# ---------- functions ----------


class Task(Generic[P, R, Sent]):
    """A function that can be put in the queue. A plain call works as before."""

    def __init__(
        self, func: Callable[P, R], name: str, send: Callable[[str, dict[str, Any]], Sent]
    ) -> None:
        functools.update_wrapper(self, func)
        self.func = func
        self.name = name
        self._send = send
        self._signature = inspect.signature(func)
        for arg in self._signature.parameters.values():
            # args travel by name, so every one of them needs it
            if arg.kind not in (arg.POSITIONAL_OR_KEYWORD, arg.KEYWORD_ONLY):
                raise TypeError(f"job {name!r}: argument {str(arg)!r} has no fixed name")

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.func(*args, **kwargs)

    def add(self, *args: P.args, **kwargs: P.kwargs) -> Sent:
        """Puts the call in the queue. Wrong arguments fail here, not in the worker."""
        return self._send(self.name, dict(self._signature.bind(*args, **kwargs).arguments))


class JobBook(ABC, Generic[Sent]):
    """All jobs of one client by name. A worker runs only what is written here."""

    _async_jobs: ClassVar[bool]

    def __init__(self) -> None:
        self._tasks: dict[str, Task[..., Any, Sent]] = {}
        self._stopping = False
        self._works = False

    @abstractmethod
    def _send(self, name: str, args: dict[str, Any]) -> Sent: ...

    def add(self, name: str, /, **args: Any) -> Sent:
        """Puts a job in the queue by name, when its function lives in another program."""
        return self._send(name, args)

    @overload
    def job(self, func: Callable[P, R], /) -> Task[P, R, Sent]: ...
    @overload
    def job(self, /, *, name: str) -> Callable[[Callable[P, R]], Task[P, R, Sent]]: ...

    def job(self, func: Callable[..., Any] | None = None, /, *, name: str | None = None) -> Any:
        """Makes a function a job: ``@queue.job`` or ``@queue.job(name="email")``."""
        if func is None:
            return functools.partial(self._register, name=name)
        return self._register(func, name)

    def _register(self, func: Callable[P, R], name: str | None) -> Task[P, R, Sent]:
        name = name or func.__name__
        if inspect.iscoroutinefunction(func) and not self._async_jobs:
            raise TypeError(f"job {name!r} is async, it needs AsyncSpindle")
        # two functions with one name: the worker would run the wrong one
        old = self._tasks.get(name)
        if old and _place(old.func) != _place(func):
            raise ValueError(f"job {name!r} already exists, give another name: job(name=...)")
        task = Task(func, name, self._send)
        self._tasks[name] = task
        return task

    def stop(self) -> None:
        """Ends work() when its jobs are finished. Safe from any thread and before work()."""
        self._stopping = True

    @contextmanager
    def _working(self) -> Iterator[None]:
        if self._works:
            raise RuntimeError("work() already runs, one is enough: give it more threads or tasks")
        self._works = True
        try:
            yield
        finally:
            self._works = False
            self._stopping = False  # work() can be called again


def _place(func: Callable[..., Any]) -> tuple[str, str]:
    # same place = same function loaded again, by a notebook or importlib.reload
    return func.__module__, func.__qualname__
