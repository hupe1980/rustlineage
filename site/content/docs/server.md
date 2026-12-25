+++
title = "Server"
description = "Collect lineage from any OpenLineage producer and ask it questions — standalone with one command, or as a router inside your own service."
weight = 7
+++

A lineage server for any OpenLineage producer, as one command or a router inside your service: what
a job reads and writes, how its runs went, what feeds a table, down to columns.

## Run it

```bash
brew install hupe1980/tap/rustlineage   # or: cargo install rustlineage --features cli
rustlineage serve --store lineage.jsonl
```

It listens on `http://127.0.0.1:5000`, Marquez's port: point producers at it with
`OPENLINEAGE_URL=http://127.0.0.1:5000`.
Without `--store` events live in memory and are gone when it stops. See [the command line](@/docs/cli.md)
for every option.

Open <http://127.0.0.1:5000/> for the [console](@/docs/console.md): every job's latest run, the
graph around any job or dataset down to columns, runs with their errors, events as they arrive.
`rustlineage serve --demo` fills it with a week of a demo pipeline.

## Send to it

Ingest is Marquez-compatible: `POST /api/v1/lineage` with one event as JSON, plain or
`Content-Encoding: gzip`. Any number of them, up to 1,000, go to
[`/api/v1/lineage/batch`](#batches).

| Answer | When |
|---|---|
| `201 {"seq": 7}` | stored at sequence number 7 |
| `200 {"duplicate": true}` | already stored: a run event with the same content, or a job or dataset event identical to the last one stored for it |
| `400` | a body that is not JSON or not valid gzip, or not an OpenLineage event; `problems` lists every problem with its JSON path |
| `401` | `serve --token` is set and the request has no matching `Authorization: Bearer`; the answer carries `WWW-Authenticate: Bearer` |
| `413` | over a [limit](#limits) |
| `415` | a `Content-Type` other than JSON, or a `Content-Encoding` other than gzip |
| `503` | the store failed; nothing was indexed, the client retries |

Errors are JSON:

```json
{"error": "the event breaks the OpenLineage spec",
 "problems": [{"path": "job.namespace", "message": "is empty"}]}
```

### Batches

`POST /api/v1/lineage/batch` takes a JSON array of events and stores the good ones in one write —
with `--sync`, one disk flush for all of them. The answer is the OpenLineage API's: `200` when at
least one event was accepted (or the array was empty), `400` when none was.

```json
{"status": "partial_success",
 "summary": {"received": 3, "successful": 2, "failed": 1, "retriable": 0, "non_retriable": 1},
 "failed_events": [{"index": 1, "reason": "1 problem in event\n  job.name: is empty", "retriable": false}]}
```

`index` is the event's position in the array. Duplicates count as successful. When the store fails,
the answer is `503` and nothing of the batch was kept: send it again.

## Ask it

| Route | Answers |
|---|---|
| `GET /api/v1/namespaces` | every namespace with its job and dataset counts |
| `GET /api/v1/namespaces/{ns}/jobs` | jobs, most recently updated first, with inputs, outputs and the latest run; `offset`, `limit` (100, ≤ 1,000) |
| `GET /api/v1/namespaces/{ns}/jobs/{name}` | one job: latest facets, recent runs |
| `GET /api/v1/namespaces/{ns}/datasets` | datasets, most recently updated first, with the jobs that write and read them; `offset`, `limit` |
| `GET /api/v1/namespaces/{ns}/datasets/{name}` | one dataset: latest facets, column lineage |
| `GET /api/v1/runs/{id}` | one run: state, start and end, facets, datasets, its events |
| `GET /api/v1/lineage?type=…&namespace=…&name=…` | the lineage graph (below) |
| `GET /api/v1/search?q=…` | jobs and datasets by name, best match first (exact, prefix or last segment, substring, namespace); `limit` (20, ≤ 100) |
| `GET /api/v1/events?after=…` | recent events as stored, oldest first; `limit` (100, ≤ 1,000) |
| `GET /api/v1/stream` | live events as server-sent events |
| `GET /api/v1/openapi.json` | all of the above as OpenAPI 3.1 |
| `GET /healthz` | liveness |

An unknown namespace, job, dataset or run is `404`; a malformed query parameter is `400`.
Ingest is Marquez-compatible; this read API is the server's own.

Namespaces and names go into paths percent-encoded: `s3://lake` is `s3%3A%2F%2Flake`.

A run's state is its latest event by event time, not arrival: a `COMPLETE` that arrives before a
late `RUNNING` still ends the run, and `OTHER` events only add facets. Facets are the latest
values by event time; a facet sent with `"_deleted": true` is removed.

### What a job reads and writes

The graph shows lineage as it is, not everything that ever was. A job's datasets are those its job
events declare, and those its runs report, from the newest back to the last `COMPLETE` one that
names datasets. A run that is still going or failed adds datasets but removes none. Column lineage
follows: a job's newer report for a dataset replaces its older one, and goes when the job stops
writing the dataset. Every run keeps its own datasets under `/api/v1/runs/{id}`.

Datasets come from an event's `inputs` and `outputs`, and from `lineage` facets on its job and
datasets. Column lineage comes from `columnLineage` and `lineage` facets.

### Lineage graphs

```bash
curl 'localhost:5000/api/v1/lineage?type=dataset&namespace=s3://lake&name=marts/daily_sales&direction=upstream'
```

```json
{"nodes": [
   {"id": "dataset:s3://lake:marts/daily_sales", "type": "dataset", "namespace": "s3://lake", "name": "marts/daily_sales"},
   {"id": "job:analytics:daily_sales", "type": "job", "namespace": "analytics", "name": "daily_sales", "state": "COMPLETE"},
   {"id": "dataset:postgres://db:5432:shop.public.sales", "type": "dataset", "namespace": "postgres://db:5432", "name": "shop.public.sales"}],
 "edges": [
   {"from": "dataset:postgres://db:5432:shop.public.sales", "to": "job:analytics:daily_sales"},
   {"from": "job:analytics:daily_sales", "to": "dataset:s3://lake:marts/daily_sales"}],
 "truncated": false}
```

| Parameter | |
|---|---|
| `type`, `namespace`, `name` | where to start: a `job` or a `dataset` |
| `direction` | `upstream` (where data comes from), `downstream` (where it goes), `both` (default) |
| `depth` | hops from the start, 3 by default, at most 20 |
| `columns=true` | follow column lineage from the dataset's fields instead |

Job nodes carry `state`, their latest run's state, so a graph shows what failed without another
request. Edges point the way data flows. Node ids are unique but not meant to be parsed: namespaces contain
`:` and `/`. A graph over the node cap stops growing and says `"truncated": true`.

### Live events

`GET /api/v1/stream` sends each event as a server-sent event: the sequence number as `id`, the
event JSON as `data`. A reconnecting `EventSource` sends `Last-Event-ID` and gets what it missed
from the recent events first; `?after=0` replays every recent event. A subscriber that falls behind
never slows ingest down: it catches up from the recent events, and a `lagged` event says how many
had already aged out. A follower that is ahead of the server, because a server without `--store`
restarted, starts over.

`rustlineage tail` is a terminal client for this stream.

## Embed it

Run the binary when lineage is a service of its own: one process, a file, a token. Embed the
router when it belongs to a service you already run — behind your authentication, on your port,
next to your other routes — or when your code should ask the lineage directly.

```rust
use rustlineage::server::{JsonlStore, Lineage};

let lineage = Lineage::open(JsonlStore::open("lineage.jsonl")?).await?;
let app = axum::Router::new()
    .route("/", axum::routing::get(home))
    .nest("/lineage", lineage.router());
axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, app).await?;
```

The feature is `server` (`cargo add rustlineage --no-default-features --features server` without the
client); it brings axum 0.8 and tokio, and `router()` is an axum 0.8 `Router`. `Lineage` is a cheap handle:
clone it into your handlers and ask it directly — `lineage.job(ns, name)`, `lineage.graph(&query)`,
`lineage.ingest(event)`, `lineage.subscribe()`. The router carries no authentication: put it behind
yours.

Producers point at the prefix with a trailing slash — the client joins the endpoint the way
Python's `urljoin` does: `OPENLINEAGE_URL=http://host:8080/lineage/`.

With the `ui` feature the router also serves the [console](@/docs/console.md), at `/lineage/ui/`
here: it uses relative addresses only, so any prefix works. Without it the router is the API
alone.

### Stores

| Store | |
|---|---|
| `MemoryStore` | the newest 100,000 events in memory (`with_capacity` to change) |
| `JsonlStore` | a file of OpenLineage events, one JSON per line |

`JsonlStore` writes each event before the server indexes or acknowledges it. One process owns the
file; a second one is refused. A last line cut short by a crash is truncated, with a warning, on
the next start, and a write that fails half-way is taken back. `.durability(Durability::Sync)` syncs every event to disk (survives power loss,
costs a disk flush per event or batch); the default hands it to the operating system (survives the process
crashing). The file is plain OpenLineage JSON lines: the client's file transport writes the same
format, and `rustlineage check` reads it.

Your own store is two methods; the server rebuilds everything from `replay` at start:

```rust
#[rustlineage::server::async_trait]
impl Store for Postgres {
    async fn append(&self, events: &[StoredEvent]) -> std::io::Result<()> {
        // insert into lineage_events (seq, json) values …  — all or none
    }
    async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> std::io::Result<()> {
        // select seq, json from lineage_events order by seq  — each(StoredEvent::new(seq, json))
    }
}
```

## Limits

Whatever producers send, memory and work stay bounded. Change them with
`Lineage::open_with(store, Limits { … })`.

| Limit | Default | Past it |
|---|---|---|
| `max_body` | 4 MiB, before and after gzip | 413; decompression stops at the limit |
| JSON nesting | 128 levels | 400 |
| `max_facets` | 1,000 per event | 413 |
| `max_column_edges` | 10,000 sources and fields in the lineage facets of an event | 413 |
| `max_batch` | 1,000 events | 413 |
| `runs_per_job` | 100 | the oldest run is forgotten by the index (the store keeps it) |
| `events_per_run` | 1,000 | the oldest event of the run is forgotten |
| `recent_events` | 10,000 | for `/events` and stream resume |
| `graph_nodes` | 1,000 | the graph is cut, `truncated: true` |
| `stream_buffer` | 1,024 | a slower subscriber catches up from recent events |
| page size | 100 | `limit` up to 1,000, capped |

On a laptop, [`benches/server.rs`](https://github.com/hupe1980/rustlineage/blob/main/benches/server.rs)
measures about 15 µs to ingest an event in memory and 35 ms to replay 10,000 from a file. Synced to
disk, one event takes about 4 ms and a batch of 1,000 about 11 ms.

## Tests

With the `testing` and `server` features, `rustlineage::testing::server()` starts a real server on
an ephemeral port inside your test: point a client at `server.url`, assert on `server.lineage`. See
[testing](@/docs/testing.md).
