# rustlineage

[OpenLineage](https://openlineage.io) for Rust: a typed model, an async client, and a lineage
server with a web console — one command or embedded.

OpenLineage is the open standard, used by Airflow, Spark, dbt and Flink, for reporting what each
run of a job read and wrote; backends such as [Marquez](https://marquezproject.ai) turn those
reports into a lineage graph. This crate lets Rust jobs report it, and is such a backend too.

**[Documentation](https://hupe1980.github.io/rustlineage)** · [API reference](https://docs.rs/rustlineage) · [Changelog](CHANGELOG.md)

<p align="center">
<a href="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/job.webp"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/job-dark.webp"><img src="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/job.webp" alt="The console on a job whose latest run failed: its lineage graph, documentation, runs and SQL" width="100%"></picture></a>
</p>

<table>
<tr>
<td width="33%"><a href="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/overview.webp"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/overview-dark.webp"><img src="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/overview.webp" alt="Overview: every job with its latest run, failures first, and the datasets of each namespace" width="100%"></picture></a></td>
<td width="33%"><a href="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/columns.webp"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/columns-dark.webp"><img src="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/columns.webp" alt="Column lineage of a mart traced back to the raw tables" width="100%"></picture></a></td>
<td width="33%"><a href="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/run.webp"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/run-dark.webp"><img src="https://raw.githubusercontent.com/hupe1980/rustlineage/main/site/static/screenshots/run.webp" alt="A failed run: its times, parent run, the SQL error with its stack trace and its events" width="100%"></picture></a></td>
</tr>
<tr>
<td align="center">Overview</td>
<td align="center">Column lineage</td>
<td align="center">A failed run</td>
</tr>
</table>

- **Spec-exact.** All 40 core facets of OpenLineage 1.55.0 are typed and tested against the
  official JSON schemas; events from the Python and Java clients round-trip unchanged (the same JSON, empty facet maps
  aside).
- **Never lossy.** Unknown members and custom facets survive a read and a write unchanged.
- **Small when you want it.** `default-features = false` is the model alone: serde,
  serde_json, jiff, uuid, thiserror. No runtime, no HTTP stack.
- **Drop-in configuration.** `openlineage.yml` and `OPENLINEAGE_*` mean what they mean for the
  Python and Java clients.
- **Lineage never breaks the job.** Every emit ends within a bound, a full queue drops instead of
  blocking, and validation reports every problem at once with its JSON path.
- **Testable.** A recording client checks your events against the official schemas in plain
  `cargo test`.
- **A server in one command.** `rustlineage serve` takes events from any OpenLineage producer,
  answers lineage graphs down to columns, and shows them in a console: what failed, what feeds
  what, every run and event, live.

```bash
cargo add rustlineage
cargo add rustlineage --no-default-features   # the model only
```

## The model

```rust
use rustlineage::facets::{Schema, Sql};
use rustlineage::{Dataset, Event, Job, RunEvent};
use uuid::Uuid;

let job = Job::new("analytics", "daily_sales").with(Sql::new("insert into agg select ..."));
let event: Event = RunEvent::complete(Uuid::now_v7(), job)
    .input(Dataset::postgres("db:5432", "shop.public.sales"))
    .output(Dataset::s3("lake", "agg/daily_sales").with(Schema::from_fields([("day", "DATE")])))
    .with_producer("https://github.com/acme/etl")
    .into();

event.validate()?;
```

`with` fills each facet's `_schemaURL`; `with_producer` fills `_producer` wherever it is missing.
Read facets back as types, `None` when absent or marked `_deleted`:

```rust
let schema: Option<Schema> = dataset.facet()?;
```

Custom facets go in the same map as raw JSON:

```rust
run.facets.insert("acme_cost", serde_json::json!({
    "_producer": "https://github.com/acme/etl",
    "_schemaURL": "https://acme.example/facets/cost.json",
    "dollars": 0.42
}));
```

### Dataset names

Constructors follow the [naming conventions](https://openlineage.io/docs/spec/naming), so lineage
from different producers joins up:

| Constructor | Namespace | Name |
|---|---|---|
| `Dataset::postgres("db:5432", "app.public.t")` | `postgres://db:5432` | `app.public.t` |
| `mysql`, `mssql`, `trino`, `redshift` | `{scheme}://{host}:{port}` | as the table |
| `Dataset::kafka("b1:9092,b2:9092", "orders")` | `kafka://b1:9092` | `orders` |
| `Dataset::bigquery("proj.ds.t")` | `bigquery` | `proj.ds.t` |
| `Dataset::snowflake("org-account", "db.sch.t")` | `snowflake://org-account` | `db.sch.t` |
| `s3`, `gcs`, `adls`, `azure_blob`, `hdfs`, `file` | `s3://bucket`, `gs://bucket`, … | the key or path |
| `Dataset::iceberg(Catalog::iceberg_glue(region, account), "db.t")` | `arn:aws:glue:{region}:{account}` | `table/db/t` |

`Dataset::iceberg` also attaches the `catalog` facet. Anything else: `Dataset::new(namespace, name)`.

### Validation

`Event::validate` returns every problem with its JSON path:

```text
3 problems in event
  producer: "not a uri" is not an absolute URI
  job.name: is empty
  run.facets.acme_cost._schemaURL: is missing
```

## The client

```rust
use rustlineage::{Client, Dataset};

let client = Client::from_env()?; // openlineage.yml or OPENLINEAGE_* — like every other client

let rows = client
    .run("analytics", "daily_sales")
    .input(Dataset::postgres("db:5432", "shop.public.orders"))
    .output(Dataset::s3("lake", "marts/daily_sales"))
    .scope(async |run| load().await) // START, then COMPLETE — or FAIL with the error
    .await?;                          // your result, untouched

client.shutdown(Duration::from_secs(5)).await;
```

`scope` returns the body's result unchanged; a lineage backend that is down is logged and counted,
never turned into your job's error. For control, `start()` gives a run guard with `running`,
`complete`, `fail(&err)` and `abort`; a guard dropped without one of them is logged.
`.parent(&run)` links a child run to its parent and the root of the tree.

### Configuration

The same files and variables as the Python and Java clients, so one `openlineage.yml` serves a
mixed estate:

```yaml
transport:
  type: http
  url: https://lineage.example.com
  compression: gzip
  auth:
    type: api_key # the key from OPENLINEAGE__TRANSPORT__AUTH__APIKEY, kept out of the file
```

Looked up in `$OPENLINEAGE_CONFIG`, `./openlineage.yml`, `~/.openlineage/openlineage.yml` (or the
path given to `Client::from_file`), merged with `OPENLINEAGE__TRANSPORT__URL=…` style variables;
`OPENLINEAGE_URL` + `OPENLINEAGE_API_KEY` work too, and `OPENLINEAGE_DISABLED=true` turns it all
off. Transports: `http` (API key, JWT, OAuth2 client credentials, custom CA, mTLS, gzip), `console`
(standard error), `file`, `composite`, `kafka`. Tags, environment-variable facets and job filters
come from the same file.

The client logs once which source it used and where events go, without credentials;
`client.source()` and `client.destination()` return the same, so a service can refuse plaintext at
startup with `client.destination().plaintext()`. Errors name the file and the key:

```text
configuration error in ./openlineage.yml at `transport.verify`: turning TLS verification off is not supported; trust a private CA with sslContext.caCertPath
```

Or in code: `Client::builder().url("https://lineage.example.com").api_key(key).build()?`; every
credential parameter takes a `SecretString` as well as a string.

### Delivery

- `emit(event).await` validates, sends, retries `408`, `429`, `500`, `502`, `503`, `504` with capped exponential backoff and
  `Retry-After`, and returns when the backend accepted it — always within the retry policy's
  `max_elapsed` (60 s by default).
- `spawn_emit(event)` never waits: one ordered background worker, a bounded queue (10,000), and a
  full queue drops and counts instead of blocking your job.
- `flush(timeout)` and `shutdown(timeout)` report what was still pending; `stats()` counts sent,
  failed, dropped and retried events.
- `prepare(event)` gives you the event exactly as it will be sent — tags, facets, producer — or why
  it will not be; send that same copy and what you show is what the backend got.

A custom transport is one method:

```rust
#[rustlineage::async_trait]
impl Transport for MyQueue {
    async fn send(&self, event: &Event) -> rustlineage::Result<()> { /* … */ }
}
```

### Testing

With the `testing` feature, lineage becomes something you assert on — no backend, no network:

```rust
let (client, recorder) = rustlineage::testing::client();
my_job(&client).await;

let run = recorder.single_run("analytics", "daily_sales");
assert!(run.completed());
assert_eq!(run.inputs(), ["postgres://db:5432/shop.public.orders"]);
recorder.assert_valid();        // every event and facet against the official schemas, bundled
recorder.assert_all_finished(); // no run left without COMPLETE, FAIL or ABORT
```

## The server

```bash
brew install hupe1980/tap/rustlineage      # or: cargo install rustlineage --features cli
rustlineage serve --demo                   # a week of a demo pipeline: open http://127.0.0.1:5000/
rustlineage serve --store lineage.jsonl    # yours: OPENLINEAGE_URL=http://127.0.0.1:5000
rustlineage tail                           # events as they arrive, in a second terminal
```

The [console](https://hupe1980.github.io/rustlineage/docs/console/) at `/ui/` shows every job's latest run, the graph
around any job or dataset down to columns, runs with their errors and stack traces, and events as
they arrive. It is part of the binary; everything a producer sends is shown as text. `rustlineage tail` prints:

```text
10:00:00  START     analytics/daily_sales  postgres://db:5432/shop.public.orders → ·  run …2c3d4e5f
10:04:12  COMPLETE  analytics/daily_sales  postgres://db:5432/shop.public.orders → s3://lake/marts/daily_sales  run …2c3d4e5f
```

Ingest is Marquez-compatible (`POST /api/v1/lineage`, plain or gzip), so Airflow, Spark, dbt and
the Python and Java clients send to it unchanged. Ask it what feeds a table, down to columns:

```bash
curl 'localhost:5000/api/v1/lineage?type=dataset&namespace=s3://lake&name=marts/daily_sales&direction=upstream&columns=true'
```

The store is a file of plain OpenLineage JSON lines — the client's file transport writes the same
format, so a recorded file can be served as is. Memory and work stay bounded whatever producers
send (body size, facets, runs per job, graph size); `--token` protects it when it listens beyond
loopback.

Embedded, it is a library: open a store, mount the router.

```rust
use rustlineage::server::{JsonlStore, Lineage};

let lineage = Lineage::open(JsonlStore::open("lineage.jsonl")?).await?;
let app = axum::Router::new().nest("/lineage", lineage.router()); // API and console, next to your routes
let job = lineage.job("analytics", "daily_sales");                 // or query it from Rust
```

`rustlineage check events.jsonl` validates events from files or standard input, with every problem
and its JSON path.

## Features

| Feature | Default | Adds |
|---|---|---|
| `client` | yes | `Client`, configuration, HTTP, file, console and composite transports |
| `kafka` | no | `KafkaTransport` |
| `testing` | no | `rustlineage::testing`: a recording client with schema assertions; with `server`, an in-process server |
| `server` | no | `rustlineage::server`: store, index, axum router; needs no client |
| `ui` | no | the console, embedded in the router at `ui/` |
| `cli` | no | the `rustlineage` binary: `serve`, `tail`, `check`; includes `client`, `server` and `ui` |

## Docs

[Getting started](https://hupe1980.github.io/rustlineage/docs/getting-started/) · [The console](https://hupe1980.github.io/rustlineage/docs/console/) ·
[Configuration](https://hupe1980.github.io/rustlineage/docs/configuration/) · [Delivery](https://hupe1980.github.io/rustlineage/docs/delivery/) ·
[Testing](https://hupe1980.github.io/rustlineage/docs/testing/) · [Server](https://hupe1980.github.io/rustlineage/docs/server/) · [Command line](https://hupe1980.github.io/rustlineage/docs/cli/) ·
[Security](https://hupe1980.github.io/rustlineage/docs/security/) · [Troubleshooting](https://hupe1980.github.io/rustlineage/docs/troubleshooting/) ·
[API reference](https://docs.rs/rustlineage)

## Development

```bash
just ci        # fmt, clippy, model-only and server-only builds, tests, cargo-deny, package
just ui-check  # the console: types, accessibility, security and contrast tests (Node)
just serve     # the server from source (`just serve --demo`)
just ui-dev    # the console with hot reload, against `just serve --demo`
just site      # the documentation site, at http://127.0.0.1:1111
just shots     # the console's screenshots for the site
just e2e       # against a real Marquez (Docker)
just kafka     # Kafka round trip (a broker on localhost:9092)
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
