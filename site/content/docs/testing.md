+++
title = "Testing"
description = "Assert on lineage in cargo test: a recording client that checks every event against the official OpenLineage schemas."
weight = 6
+++

Enable the `testing` feature for your tests:

```sh
cargo add --dev rustlineage --features testing
```

`testing::client()` returns a client whose events land in a `Recorder` instead of a backend:

```rust
use rustlineage::{EventType, testing};

#[tokio::test]
async fn daily_sales_reports_its_lineage() {
    let (client, recorder) = testing::client();

    my_pipeline::daily_sales(&client).await.unwrap();

    let run = recorder.single_run("analytics", "daily_sales");
    assert_eq!(run.event_types(), [EventType::Start, EventType::Complete]);
    assert_eq!(run.inputs(), ["postgres://db:5432/shop.public.orders"]);
    assert_eq!(run.outputs(), ["s3://lake/marts/daily_sales"]);

    recorder.assert_valid();
    recorder.assert_all_finished();
}
```

| | |
|---|---|
| `recorder.events()` | everything sent, in order |
| `recorder.single_run(ns, name)` | the one run of that job; with none it panics listing the jobs that were recorded, with several it lists their run ids |
| `RecordedRun` | `id()`, `events()`, `event_types()`, `inputs()`, `outputs()`, `completed()`, `failed()` |
| `recorder.assert_valid()` | every event against `OpenLineage.json` and every official facet against its schema (1.55.0, bundled — no network); custom facets are left alone |
| `recorder.assert_all_finished()` | every started run has COMPLETE, FAIL or ABORT |
| `recorder.clear()` | forget what was recorded |

A violation names the event, the JSON path and the rule:

```text
1 schema violation(s):
  event 0 (Start ns/job) at /outputs/0/facets/schema/fields/0: "name" is a required property
```

## Against a real server

With the `testing` and `server` features, a real lineage server starts inside your test on an
ephemeral port — the whole HTTP path, no Docker:

```rust
let server = rustlineage::testing::server().await;
let client = Client::builder().url(&server.url).build()?;
my_job(&client).await;

let job = server.lineage.job("analytics", "daily_sales").unwrap();
assert_eq!(job.runs[0].state, EventType::Complete);
```

`testing::serve(lineage)` does the same for a `Lineage` you opened yourself, for example over a
store that fails on purpose.
