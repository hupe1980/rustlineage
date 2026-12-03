+++
title = "Delivery"
description = "What emit, spawn_emit, flush and shutdown promise when the backend is slow, down or picky — and why lineage never breaks the job."
weight = 5
+++

Lineage is a side channel: it must never slow a job down without bound.

## `emit`

`client.emit(event).await`:

1. drops run events of [filtered](@/docs/configuration.md#tags-facets-and-filters) jobs, adds configured
   tags and facets, fills a missing `producer`;
2. validates the event — an invalid one is not sent, and the error lists every problem with its
   JSON path;
3. serialises it — events over 8 MiB are refused with their size;
4. sends it, retrying connection errors and `408`, `429`, `500`, `502`, `503`, `504` — or, when
   the configuration names a `status_forcelist`, `408`, `429` and those.

| `RetryPolicy` | Default | |
|---|---|---|
| `attempts` | 6 | first try included |
| `backoff` | 300 ms | doubled per retry |
| `max_delay` | 30 s | cap per wait, also for `Retry-After` |
| `max_elapsed` | 60 s | cap for the whole emit |

`client.prepare(event)` runs steps 1 and 2 without sending and returns
`Prepared::Ready(event)` — the event exactly as it will be sent — or `Prepared::Skipped(reason)`
(disabled, or which filter matched). Preparing a prepared event changes nothing, so an application
can keep the copy it shows (a "last sent" endpoint) and send that same event.

The run guard's `start`, `complete`, `fail` and `abort` use `emit` and return its error. `scope`
logs and counts lineage failures — events the backend refused and events that failed validation —
and returns only the body's own result.

## Which to use

- `emit` when the event should be delivered before the job moves on: batch jobs, the start and end
  of a run. It waits up to `max_elapsed`.
- `spawn_emit` on hot paths that must not wait — a request handler, a streaming loop — where a
  bounded loss under pressure is acceptable. Call `shutdown` before the process exits.

## `spawn_emit`

`client.spawn_emit(event)` validates and queues, then returns — it never waits. One background
worker sends in order with the same retry policy.

| Situation | Result |
|---|---|
| queue has room | `Ok(())` |
| queue full (default capacity 10,000) | `Err(QueueFull)`, counted in `stats().dropped`, warned at the 1st, 2nd, 4th, 8th … drop |
| client shut down | `Err(Closed)` |
| called outside a Tokio runtime | `Err(NoRuntime)` |

## Flush and shutdown

```rust
let report = client.flush(Duration::from_secs(5)).await;     // wait for the queue
let report = client.shutdown(Duration::from_secs(5)).await;  // refuse more, drain, stop
if !report.is_complete() {
    tracing::warn!(pending = report.pending, "lineage events lost at shutdown");
}
```

`shutdown` stops accepting events at once, delivers what is queued for up to the timeout, then
stops the worker; what is left is in `report.pending`. `stats()` gives `sent`, `failed`, `dropped` and `retried` at any time.

## Errors

| `Error` | Retried | Meaning |
|---|---|---|
| `Http { status, body, .. }` | the statuses above | at most 4 KiB of the body, control characters escaped, secrets masked |
| `Transport { .. }` | when marked retryable | connection refused, TLS, broker unavailable |
| `Timeout` | — | an attempt was still running at `max_elapsed`; the event may or may not have arrived |
| `Validation(problems)` | no | the event is not valid OpenLineage |
| `PayloadTooLarge` | no | over 8 MiB serialised |
| `Composite` | when every child is retryable | no child of a composite accepted the event |
| `Config` | — | at construction only |
