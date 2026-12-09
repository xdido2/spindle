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
| `CONFIRM <id>` | Mark a taken job as done                | `OK` or `NOT_FOUND`                 |

A bad command gets a reply that starts with `Err:`, and the connection stays
open.

## How it works

- `src/queue.rs`: the in-memory queue (add, take, confirm).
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
their own copy.

## Not done yet

- Return a taken job to the queue if it is not confirmed in time, and set it
  aside after 3 tries.
- Save every change to a file so nothing is lost after a restart.
