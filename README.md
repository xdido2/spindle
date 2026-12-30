# spindle

A small job queue server written in Rust, using only the standard library.

Programs talk to it over a plain text TCP connection, so any language works.
One line is one command, and every command gets one line back.

- Every `OK` is already on disk. It survives `kill -9` and a power cut.
- A job that a worker took and did not finish comes back by itself.
- A job that fails too many times is set aside, where you can see it, retry it
  or drop it.

## Run

```
cargo run --release
```

The server listens on `127.0.0.1:8084` and keeps its data in `queue.log` in the
current folder.

```
nc 127.0.0.1 8084
```

Type a command and press Enter:

```
ADD send the report
OK 1
ADD call back
OK 2
TAKE
OK 1 1 send the report
CONFIRM 1 1
OK
```

## Protocol

Commands are not case sensitive. Every line ends with `\n`.

| Command              | What it does                           | Reply                              |
|----------------------|----------------------------------------|------------------------------------|
| `ADD <text>`         | Put a job in the queue                 | `OK <id>`                          |
| `TAKE`               | Take the oldest job                    | `OK <id> <try> <text>` or `EMPTY`  |
| `CONFIRM <id> <try>` | Mark a taken job as done               | `OK`, `EXPIRED` or `NOT_FOUND`     |
| `DEAD`               | Show the first job set aside           | `OK <id> <tries> <text>` or `EMPTY`|
| `DEAD <id>`          | Show the next one after this id        | same                               |
| `RETRY <id>`         | Put a job set aside back in the queue  | `OK <new id>` or `NOT_FOUND`       |
| `DROP <id>`          | Delete a job set aside                 | `OK` or `NOT_FOUND`                |
| `STATS`              | Count the jobs                         | `OK waiting=2 taken=1 dead=0 journal_bytes=310` |
| `AUTH <token>`       | Log in, if the server has a token      | `OK`, or `Err:` and a disconnect   |
| `PING`               | Check that the server is alive         | `PONG`                             |

**Errors.** A bad command gets a line that starts with `Err:`, and the
connection stays open. The same goes for a change that could not be saved, for
example on a full disk: the change is not made.

**Text of a job** is one line of UTF-8. Spaces at both ends are cut off. For
anything bigger than a word or two send JSON: it never has a raw line break
inside.

**Tries.** A job that is not confirmed within 30 seconds goes back to the queue,
and the next `TAKE` gives it with the next try number. After 3 tries it is set
aside. `CONFIRM` needs the try number so that a slow worker cannot confirm a job
that another worker has now:

- `OK`: the job is done and gone;
- `EXPIRED`: this try is over, the job went back to the queue, to another worker
  or was set aside;
- `NOT_FOUND`: no such job or no such try. A job that is already confirmed gives
  this too.

`RETRY` gives the job a new id and all its tries again.

## What your program must be ready for

**A job can come twice.** The worker did the job but died before `CONFIRM`, or
was slower than the timeout: the job goes to another worker. Make the work safe
to repeat, for example remember finished ids in your database.

**No reply means "unknown".** If the connection breaks before the reply, the
command may be done or not. After an unanswered `ADD`, sending it again can make
a second job. After an unanswered `CONFIRM`, sending it again is safe:
`NOT_FOUND` then means that the first one worked.

**The server closes silent connections** after 5 minutes. Connect again when it
happens, or send `PING` from time to time.

**There is no waiting `TAKE`.** On `EMPTY` sleep a little and ask again.

A worker in Python:

```python
import json
import socket
import time


class Spindle:
    def __init__(self, host="127.0.0.1", port=8084, token=None):
        self.socket = socket.create_connection((host, port), timeout=15)
        self.replies = self.socket.makefile("r", encoding="utf-8", newline="\n")
        if token:
            self.ask(f"AUTH {token}")

    def ask(self, command):
        self.socket.sendall(f"{command}\n".encode())
        reply = self.replies.readline()
        if not reply.endswith("\n"):
            raise ConnectionError("no reply, the command may be done or not")
        if reply.startswith("Err"):
            raise RuntimeError(reply.strip())
        return reply.rstrip("\n")

    def add(self, job):
        return int(self.ask("ADD " + json.dumps(job)).split()[1])

    def take(self):
        reply = self.ask("TAKE")
        if reply == "EMPTY":
            return None
        _, job_id, try_no, text = reply.split(" ", 3)
        return job_id, try_no, json.loads(text)

    def confirm(self, job_id, try_no):
        return self.ask(f"CONFIRM {job_id} {try_no}")


def work(queue, do_job):
    while True:
        taken = queue.take()
        if taken is None:
            time.sleep(1)
            continue
        job_id, try_no, job = taken
        do_job(job)  # if it raises, the job comes back after the timeout
        queue.confirm(job_id, try_no)
```

## Settings

All settings are environment variables. A wrong value stops the start with a
message, the server never guesses.

| Variable                 | Default          | Meaning                                         |
|--------------------------|------------------|-------------------------------------------------|
| `SPINDLE_ADDR`           | `127.0.0.1:8084` | Address and port to listen on                   |
| `SPINDLE_JOURNAL`        | `queue.log`      | Journal file                                    |
| `SPINDLE_TIMEOUT_SECS`   | `30`             | Time for one try. Set it above your longest job |
| `SPINDLE_MAX_TRIES`      | `3`              | Tries before a job is set aside                 |
| `SPINDLE_MAX_JOBS`       | `1000000`        | Jobs in memory, the ones set aside count too    |
| `SPINDLE_MAX_LINE_BYTES` | `1048576`        | Longest command, 1024 or more                   |
| `SPINDLE_MAX_CLIENTS`    | `256`            | Connections at the same time                    |
| `SPINDLE_IDLE_SECS`      | `300`            | A silent connection is closed after this        |
| `SPINDLE_TOKEN`          | not set          | Token for `AUTH`                                |
| `SPINDLE_TOKEN_FILE`     | not set          | The same, read from a file (Docker secrets)     |
| `SPINDLE_VERBOSE`        | `0`              | `1` writes every command to the log             |

All jobs live in memory, so the memory must hold `SPINDLE_MAX_JOBS` jobs of your
size.

## Security

With a token set, only `PING` works before `AUTH <token>`. Without a token
anyone who can reach the port controls the queue, and the server warns about it
when the address is not local.

There is no TLS: the token and the jobs travel as plain text. Keep the port in a
private network, or put a TLS proxy (stunnel, nginx `stream`) in front of it.
Never open it to the internet.

Texts of jobs and the token never go to the log. The journal file does hold the
texts, so protect it like a database file.

## Docker

```
docker build -t spindle .
docker run -d --name spindle --restart unless-stopped \
  -p 127.0.0.1:8084:8084 -v spindle-data:/data \
  -e SPINDLE_TOKEN=change-me spindle
```

In compose:

```yaml
services:
  spindle:
    build: .
    restart: unless-stopped
    environment:
      SPINDLE_TOKEN: ${SPINDLE_TOKEN:?set it}
    volumes:
      - spindle-data:/data

volumes:
  spindle-data:
```

Other services of the same compose file reach it at `spindle:8084`.

- Mount a folder or a volume at `/data`, not the single file `queue.log`: the
  server replaces the file when it compacts it.
- `docker stop` kills the server at once. That is on purpose and safe, because
  every `OK` is already on disk.
- Always keep a restart policy. When the server cannot trust the disk anymore,
  it stops with code 1 and reads the truth from the journal on the next start.

## systemd

```ini
[Unit]
Description=spindle job queue
After=network.target

[Service]
ExecStart=/usr/local/bin/spindle
Environment=SPINDLE_JOURNAL=/var/lib/spindle/queue.log
EnvironmentFile=-/etc/spindle.env
DynamicUser=yes
StateDirectory=spindle
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
```

## What to watch

- `PING` answers: the server is alive.
- `STATS`: `waiting` that only grows means there are not enough workers, `dead`
  above zero means jobs that need your eyes.
- Free disk space. On a full disk every change gets `Err:` until there is room.

**Backup:** copy `queue.log`, it is safe while the server works. A copy cut in
the middle of the last line is fine. Jobs confirmed after the copy come back
when you restore it.

## The journal

Every change is written to the journal and forced to disk before it is made in
memory and before the client gets a reply. One line is one event:

```
ADD 1 send the report
TAKE 1
CONFIRM 1
```

`REQUEUE` and `DEAD` are written when a job expires, `RETRY <id> <new id>` and
`DROP <id>` when you ask for them, so the journal never depends on the clock.

On start the server repeats the events:

- waiting jobs are waiting, confirmed jobs are gone, ids keep growing;
- taken jobs stay taken with the same try number, and their time starts again;
- a last line without `\n` is a write that was cut off: it is dropped;
- a broken line anywhere else stops the server with a message that names the
  line.

If a write fails halfway, the file is cut back to the last whole line. If even
that fails, or the disk does not confirm the write, the server stops without a
reply.

Finished history is dropped when the journal is over 1 MiB and twice as big as
after the last time, and on every start. The new journal is written to
`queue.log.tmp`, synced and renamed over the old one, so a crash leaves either
the old file or the new one. All commands except `PING` wait during this:
about 0.6 seconds for 85 MB of live jobs on a MacBook.

`queue.log.lock` keeps a second server away from the same journal. The file
stays after a stop, that is normal.

Stop the server and delete `queue.log` to start with an empty queue. Ids start
from 1 again then.

## Limits

- One queue for one server. For different kinds of jobs start several servers
  with their own port and journal.
- Changes go to disk one by one, so the disk sets the speed. On a MacBook it is
  200 to 300 changes a second, and one job is three changes (`ADD`, `TAKE`,
  `CONFIRM`), so 70 to 100 jobs a second. More clients don't make it faster.
  Measure it on your own server.
- One machine, no replication.

## How it works

- `src/main.rs`: start.
- `src/config.rs`: settings.
- `src/server.rs`: connections, one thread for each, and the token.
- `src/reader.rs`: cuts the stream into lines, with a limit.
- `src/commands.rs`: turns a line into a command.
- `src/handlers.rs`: runs a command on the queue and builds the reply.
- `src/queue.rs`: the queue. `apply` is the only place where jobs change, both
  for live commands and for the replay.
- `src/storage.rs`: the journal file.
- `src/logging.rs`: log lines.

## Test

```
cargo test
```

`tests/crash.rs` kills the server under load and checks that nothing with `OK`
is lost. To run it longer:

```
SPINDLE_CRASH_ROUNDS=100 cargo test --test crash
```
