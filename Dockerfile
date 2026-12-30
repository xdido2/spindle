FROM rust:1.100-alpine3.23 AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM alpine:3.23
RUN adduser -D -u 1000 -h /data spindle
COPY --from=build /app/target/release/spindle /usr/local/bin/spindle

ENV SPINDLE_ADDR=0.0.0.0:8084 \
    SPINDLE_JOURNAL=/data/queue.log

USER spindle
WORKDIR /data
VOLUME /data
EXPOSE 8084

# std can't catch SIGTERM, and process 1 ignores it, so docker stop would wait 10 seconds.
# Kill is safe: every OK is already on disk
STOPSIGNAL SIGKILL

# PING needs no token and doesn't wait for the disk
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD echo PING | nc -w 2 127.0.0.1 "${SPINDLE_ADDR##*:}" | grep -q PONG

CMD ["spindle"]
