# spindle-queue

Python client and worker for the [spindle](../../README.md) job queue. Python 3.11+,
no dependencies.

```python
from spindle import Spindle

queue = Spindle()


@queue.job
def send_email(to, text="hi"): ...


send_email.add(to="a@example.com")  # put it in the queue
queue.work(threads=8)  # run jobs until SIGTERM or Ctrl+C
```

## Install

It is not on PyPI. Install it from the repository or from a built file:

```
pip install "spindle-queue @ git+https://github.com/xdido2/spindle#subdirectory=sdk/python"
```

```
cd sdk/python && uv build     # dist/spindle_queue-0.1.0-py3-none-any.whl
```

## Connect

`Spindle()` reads the same variables as the server:

| Variable                                | Default          |
|-----------------------------------------|------------------|
| `SPINDLE_ADDR`                          | `127.0.0.1:8084` |
| `SPINDLE_TOKEN` or `SPINDLE_TOKEN_FILE` | no token         |

Or give them yourself: `Spindle("spindle:8084", token="...")`.

Make one object for the whole program and share it: it is safe between threads and after `fork`
(gunicorn, multiprocessing). It connects on the first call, so an import works even when the server
is down.

| Argument          | Default | Meaning                                                      |
|-------------------|---------|--------------------------------------------------------------|
| `timeout=`        | 10      | Seconds to wait for one reply                                |
| `retry_for=`      | 30      | Seconds to send a call again while the server does not answer |
| `connections=`    | 8       | Connections of this process, the server has 256 for everybody |

The longest call takes `retry_for + timeout`. For a web page set both lower.

## Jobs

Put jobs and the queue in one module, and import it both in the web part and in the worker:

```python
# jobs.py
from spindle import Spindle

queue = Spindle()


@queue.job
def make_report(user_id: int): ...


# web.py
from jobs import make_report

make_report.add(user_id=5)  # gives the id of the job
make_report(5)  # a plain call still works, for tests too

# worker.py
from jobs import queue

queue.work(threads=8)
```

- Arguments travel as JSON: strings, numbers, booleans, `None`, lists and dicts. A tuple comes as a
  list, keys of a dict come as strings. A `datetime` is an error right in `add()`.
- `*args` and `**kwargs` are not possible, every argument needs a name.
- The name of the function is the name of the job. After a rename old jobs don't find it, so keep
  the old name: `@queue.job(name="make_report")`.
- `queue.add("make_report", user_id=5)` works without the function, when it lives in another
  program.

## A job can come twice

The worker did the job and died before it told the server, or a reply was lost: the job runs again.
Every copy has the same `key`, also after a retry. Remember finished keys in your database:

```python
from spindle import current_job


@queue.job
def charge(user_id, amount):
    job = current_job()  # id, try_no, name, key, args. None in a plain call
    with db.transaction():
        if job and not db.insert_if_new("done_jobs", job.key):
            return
        ...
```

## When something goes wrong

| What                         | What happens                                                    |
|------------------------------|-----------------------------------------------------------------|
| The job raised an error      | It is in the log. The job comes back after `SPINDLE_TIMEOUT_SECS` of the server, and after `SPINDLE_MAX_TRIES` it is set aside |
| The job is too slow          | The server gives it to another worker, and the log says so. Set `SPINDLE_TIMEOUT_SECS` above your longest job |
| No function with this name   | Same as an error in the job                                     |
| The server is down           | `add()` tries again for `retry_for` seconds. The worker tries until the server is back, and confirms the jobs it finished |
| SIGTERM or Ctrl+C            | The worker takes no new jobs, finishes the ones it has and ends. The second signal does not wait |

A deploy that stops the worker should give it more time than your longest job takes, for example
`stop_grace_period: 60s` in compose. If it is killed earlier, the jobs come back by themselves.

Errors of a call, all of them are `SpindleError`:

- `Unavailable`: no answer. `error.maybe_done` tells if the command could be done anyway;
- `Rejected`: the server said no, for example its queue or disk is full. Nothing is changed;
- `AuthError`: the token is wrong or missing. It also ends `work()`.

An idle worker asks for jobs once a second at most, so the first job after a silence can wait up to
a second.

The log is the usual `logging.getLogger("spindle")`. Arguments of jobs and the token are never in it,
but the text of your own exceptions is.

## Look after the queue

```python
queue.ping()  # True or False, one attempt
queue.stats()  # Stats(waiting=2, taken=1, dead=1, journal_bytes=310)

for job in queue.dead():  # set aside after all tries
    print(job.id, job.tries, job.text)
    queue.retry(job.id)  # back in the queue, or queue.drop(job.id)
```

## asyncio

Same names, with `await`:

```python
from spindle import AsyncSpindle

queue = AsyncSpindle()


@queue.job
async def send_message(chat_id, text): ...


await send_message.add(chat_id=1, text="hi")
await queue.work(tasks=100)
```

A usual `def` runs in a thread and does not block the loop. It can't be interrupted, so the second
Ctrl+C waits for it.

A worker inside FastAPI. `signals=False` leaves signals to uvicorn:

```python
@asynccontextmanager
async def lifespan(app):
    worker = asyncio.create_task(queue.work(signals=False))
    yield
    queue.stop()
    await worker


app = FastAPI(lifespan=lifespan)
```

## Django

The worker is a management command:

```python
# yourapp/management/commands/work.py
class Command(BaseCommand):
    def handle(self, **options):
        queue.work(threads=8)
```

Threads live long and keep their database connections, so call
`django.db.close_old_connections()` at the start of a job.

To add a job only if the transaction is saved:

```python
transaction.on_commit(lambda: make_report.add(user_id=5))
```

## Other languages

A job is one line of JSON after `ADD`. `key` can be missing, but then copies can't be told apart:

```
ADD {"job":"make_report","key":"5f0c...","args":{"user_id":5}}
```

## Develop

```
uv run pytest -n 6     # builds the server with cargo and starts one for every test
uv run mypy
uv run ruff check
```
