# spindle

A small job queue server written in Rust, using only the standard library.

Clients talk to it over a plain text TCP connection. One line is one command,
and every command gets one line back.

## Run

```
cargo run
```

The server listens on `127.0.0.1:8084`.

## Try it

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
OK 1 send the report
CONFIRM 1
OK
```

You can also send several commands at once:

```
printf 'ADD a\nADD b\nTAKE\n' | nc -w 1 127.0.0.1 8084
```

## Protocol

Commands are not case sensitive. Every line ends with `\n`.

| Command        | What it does                            | Reply                               |
|----------------|-----------------------------------------|-------------------------------------|
| `ADD <text>`   | Put a job in the queue                  | `OK <id>`                           |
| `TAKE`         | Take the oldest job                     | `OK <id> <text>` or `EMPTY`         |
| `CONFIRM <id>` | Mark a taken job as done                | `OK`, `EXPIRED` or `NOT_FOUND`      |
| `PING`         | Check that the server is alive          | `PONG`                              |

A bad command gets a reply that starts with `Err:`, and the connection stays
open. The same goes for a change that could not be saved to disk: the reply is
`Err:` and the change is not made.

A taken job that is not confirmed within 30 seconds goes back to the queue.
After 3 tries it is set aside and never handed out again. A `CONFIRM` that
comes after the 30 seconds gets `EXPIRED`; `NOT_FOUND` means the id is unknown,
was never taken, or is already confirmed.

## Saving and restart

Every change is written to the journal file `queue.log` (in the folder where
the server was started) before it is made in memory and before the client gets
a reply. One line is one event:

```
ADD 1 send the report
TAKE 1
CONFIRM 1
```

`REQUEUE <id>` and `DEAD <id>` are also written when a job expires, so the
journal never depends on the clock.

On start the server reads the journal and repeats the events, so after a crash
or `kill -9` the queue is as it was:

- waiting jobs are still waiting, confirmed jobs are gone, ids keep growing;
- jobs that were taken but not confirmed stay taken, and their 30 seconds start
  again from the restart;
- a last line without `\n` is a write that was cut off: it is dropped;
- a broken line anywhere else stops the server with a message that names the
  line, instead of guessing.

Each line is forced to disk (`sync_data`) before the reply, so a confirmed
change survives a power cut too, not only a killed process.

On start, after the replay, the journal is compacted when the current state
fits in fewer lines: finished history is dropped and only the events that give
the same state are kept. `LAST_ID <id>` keeps ids growing when the newest jobs
are already gone. The new journal is written to `queue.log.tmp`, synced and
renamed over the old one, so a crash leaves either the old file or the new one.

Delete `queue.log` to start with an empty queue.

## How it works

- `src/queue.rs`: the queue (add, take, confirm, expiry) and the replay of the
  journal on start.
- `src/storage.rs`: the journal file, and how an event becomes a line and a line
  becomes an event.
- `src/commands.rs`: turns a text line into a command.
- `src/handlers.rs`: runs a command on the queue and builds the reply.
- `src/main.rs`: the TCP server. It reads lines from a client, passes each one
  to the handler and writes the reply back.

The server is single-threaded: it serves one client at a time, and the queue
lives in memory between connections.

## Test

```
cargo test
```

Stop any server running on port 8084 first, because the integration tests start
their own copy. A copy started in a folder with an old `queue.log` replays it,
so tests that expect an empty queue need a clean folder.
