FROM rust:1-alpine AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM alpine:3
RUN adduser -D -h /data spindle
COPY --from=build /app/target/release/spindle /usr/local/bin/spindle

USER spindle
WORKDIR /data
VOLUME /data
EXPOSE 8084

# single thread: a client that sits idle blocks PING too, so keep the timeouts short
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD echo PING | nc -w 2 127.0.0.1 8084 | grep -q PONG

CMD ["spindle"]
