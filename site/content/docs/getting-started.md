+++
title = "Getting started"
description = "Report your first run from Rust and see it in the console, in five minutes."
weight = 1
+++

## 1. Add the crate

```sh
cargo add rustlineage
cargo add tokio --features macros,rt-multi-thread
```

## 2. Start a backend

Any OpenLineage backend works. The quickest is this crate's own server, in a second terminal:

```sh
brew install hupe1980/tap/rustlineage   # or: cargo install rustlineage --features cli
rustlineage serve      # http://127.0.0.1:5000
```

[Marquez](https://marquezproject.ai) listens on the same port and works the same way. Run without
`OPENLINEAGE_URL` (and without an `openlineage.yml`) and the client prints events to standard error instead.

New to OpenLineage? [How OpenLineage works](@/docs/openlineage.md) explains runs, jobs, datasets
and facets.

## 3. Report a run

```rust
use rustlineage::{Client, Dataset};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::from_env()?;

    let rows = client
        .run("analytics", "daily_sales")
        .input(Dataset::postgres("db:5432", "shop.public.orders"))
        .output(Dataset::s3("lake", "marts/daily_sales"))
        .scope(async |_run| aggregate().await)
        .await?;
    println!("{rows} rows");

    client.shutdown(Duration::from_secs(5)).await;
    Ok(())
}

async fn aggregate() -> Result<u64, std::io::Error> {
    Ok(42)
}
```

```sh
OPENLINEAGE_URL=http://localhost:5000 cargo run
```

`scope` sends START, runs your code, then COMPLETE — or FAIL with an `errorMessage` facet: the
error's message, and its `Debug` form as the stack trace (with `anyhow`, that includes every cause).
It returns your code's result; lineage problems are logged, never returned. Open <http://localhost:5000/> — the [console](@/docs/console.md) shows the job, its run and
the two datasets it connects. `rustlineage tail` prints the events as they arrive, and the API has
the same answers:

```sh
curl -s localhost:5000/api/v1/namespaces/analytics/jobs/daily_sales
```

With Marquez, open <http://localhost:3000>.

## 4. Go further

- **Facets.** `.facet(…)` adds run facets, `.job_facet(…)` job facets, `Dataset::with(…)` dataset
  facets; all 40 official facets are typed (`rustlineage::facets`).
- **Parents.** `client.run("ns", "task").parent(&dag_run)` links runs into a tree.
- **Manual control.** `start()` returns a guard; end it with `complete()`, `fail(&err)` or
  `abort()`, and send progress with `running()`.
- **Raw events.** `client.emit(event)` sends any `RunEvent`, `JobEvent` or `DatasetEvent` you build
  yourself.
- **Fire and forget.** `client.spawn_emit(event)` queues and returns at once; see
  [Delivery](@/docs/delivery.md).

In a clone of the repository: `cargo run --example quickstart`, `--example scope`, and
`--example kafka --features kafka`.
