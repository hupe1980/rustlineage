+++
title = "Troubleshooting"
description = "Fix “nothing shows up” and friends: where events go, why they are dropped, how to see them."
weight = 10
+++

Turn on logs first. The client logs through `tracing`, so your program needs a subscriber that
reads `RUST_LOG`:

```sh
cargo add tracing-subscriber --features env-filter
```

```rust
tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).init();
```

```sh
RUST_LOG=rustlineage=debug cargo run
```

## Nothing shows up in the backend

- Look for `OpenLineage client configured source=… destination=…`. It says which file or variable
  won and where events go; `client.source()` and `client.destination()` give the same answer in
  code.
- `no OpenLineage transport configured; printing events to the console (standard error)`: no file
  was found and no variable set. Check `OPENLINEAGE_CONFIG`, the working directory, and `~/.openlineage/`.
- `OpenLineage is disabled`: `OPENLINEAGE_DISABLED=true` is set.
- The job is matched by a `filters` entry.
- With `spawn_emit`, the process ended before the queue drained: call
  `client.shutdown(timeout)` before exiting and check `report.is_complete()`.

## `lineage backend answered HTTP 4xx`

- `401`/`403`: the key or token is wrong. With `jwt`/`oauth2`, the error says whether the token
  endpoint or the backend refused.
- `404`: the endpoint path is wrong. Marquez wants `api/v1/lineage` (the default); `url` should be
  the server root.
- `400`/`422`: the backend rejected the event; the error carries the start of its answer.
- `3xx`: the URL redirects (often `http` → `https`). Use the final URL.

## `event not sent: N problems in event`

The event is not valid OpenLineage. Each line names the JSON path, e.g. `job.namespace: is empty`.

## `configuration error in … at …`

The message names the file (or variables) and the exact key. Typical: a value that is not a
number (`timeout: 5s` → `timeout: 5`), `verify: false` (use `sslContext.caCertPath`), a
Python-only transport type.

## TLS errors

`invalid peer certificate: UnknownIssuer` — the backend's certificate comes from a CA the system
does not trust. Point `sslContext.caCertPath` at that CA's PEM file.

## Kafka: `kafka: send to {topic} failed: …`

A broker that is away or busy is retried until the retry policy's `max_elapsed`; a refused login or
missing permission fails at once. With `unknown topic` in the cause, the broker refuses to create
topics (`auto.create.topics.enable=false`): create the topic first.

`unknown property …` or `… is not supported` is a [configuration](@/docs/configuration.md#kafka-feature-kafka)
error: the client does not start with a property it would ignore.

## `the delivery queue is full`

The backend is slower than you produce. Raise `queue_capacity`, use `emit`, or check
`stats().failed` for a backend that is down.
