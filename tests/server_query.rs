//! The read API: lists, details, runs, graphs, events, the live stream, the OpenAPI document.
#![cfg(all(feature = "server", feature = "testing"))]

use rustlineage::facets::{ColumnLineage, InputField, Parent};
use rustlineage::server::{Direction, GraphQuery, Lineage, Page};
use rustlineage::{Dataset, Event, EventType, Job, Run, RunEvent, testing};
use serde_json::Value;
use uuid::Uuid;

fn at(time: &str) -> jiff::Timestamp {
    time.parse().unwrap()
}

fn event(e: RunEvent) -> Event {
    e.with_producer("https://example.com").into()
}

/// raw (postgres) → load → staging (s3) → model → mart (s3), with column lineage on the mart.
async fn pipeline() -> Lineage {
    let lineage = Lineage::in_memory();
    let raw = Dataset::postgres("db:5432", "shop.public.sales");
    let staging = Dataset::s3("lake", "staging/sales");
    let mart = Dataset::s3("lake", "marts/daily_sales").with(ColumnLineage::default().field(
        "revenue",
        [InputField::new("s3://lake", "staging/sales", "amount")],
    ));
    let staging_cols = Dataset::s3("lake", "staging/sales").with(ColumnLineage::default().field(
        "amount",
        [InputField::new(
            "postgres://db:5432",
            "shop.public.sales",
            "price",
        )],
    ));
    let load = RunEvent::complete(Uuid::now_v7(), Job::new("etl", "load"))
        .at(at("2026-12-03T10:00:00Z"))
        .input(raw)
        .output(staging_cols);
    let model = RunEvent::complete(Uuid::now_v7(), Job::new("etl", "model"))
        .at(at("2026-12-03T11:00:00Z"))
        .input(staging)
        .output(mart);
    lineage.ingest(event(load)).await.unwrap();
    lineage.ingest(event(model)).await.unwrap();
    lineage
}

fn ids(graph: &rustlineage::server::Graph) -> Vec<&str> {
    graph.nodes.iter().map(|n| n.id.as_str()).collect()
}

#[tokio::test]
async fn namespaces_jobs_and_datasets_are_listed() {
    let lineage = pipeline().await;
    let names: Vec<(String, usize, usize)> = lineage
        .namespaces()
        .into_iter()
        .map(|n| (n.name, n.jobs, n.datasets))
        .collect();
    assert_eq!(
        names,
        [
            ("etl".into(), 2, 0),
            ("postgres://db:5432".into(), 0, 1),
            ("s3://lake".into(), 0, 2)
        ]
    );
    let jobs = lineage.jobs("etl", Page::default());
    assert_eq!(jobs.total, 2);
    // Most recently updated first.
    assert_eq!(jobs.items[0].name, "model");
    let page = lineage.jobs(
        "etl",
        Page {
            offset: 1,
            limit: 1,
        },
    );
    assert_eq!((page.items.len(), page.items[0].name.as_str()), (1, "load"));
    let capped = lineage.jobs(
        "etl",
        Page {
            offset: 0,
            limit: 1_000_000,
        },
    );
    assert_eq!(capped.limit, 1_000);
    let staging = lineage.dataset("s3://lake", "staging/sales").unwrap();
    assert_eq!(staging.summary.producers[0].name, "load");
    assert_eq!(staging.summary.consumers[0].name, "model");
    assert_eq!(staging.columns["amount"][0].field, "price");
}

#[tokio::test]
async fn graphs_follow_the_direction_and_depth() {
    let lineage = pipeline().await;
    let up = lineage
        .graph(
            &GraphQuery::dataset("s3://lake", "marts/daily_sales")
                .direction(Direction::Upstream)
                .depth(2),
        )
        .unwrap();
    assert_eq!(
        ids(&up),
        [
            "dataset:s3://lake:marts/daily_sales",
            "job:etl:model",
            "dataset:s3://lake:staging/sales"
        ]
    );
    let deep = lineage
        .graph(&GraphQuery::dataset("s3://lake", "marts/daily_sales").depth(4))
        .unwrap();
    assert_eq!(deep.nodes.len(), 5);
    assert_eq!(deep.edges.len(), 4);
    assert!(!deep.truncated);
    let down = lineage
        .graph(
            &GraphQuery::job("etl", "load")
                .direction(Direction::Downstream)
                .depth(1),
        )
        .unwrap();
    assert_eq!(
        ids(&down),
        ["job:etl:load", "dataset:s3://lake:staging/sales"]
    );
    assert!(lineage.graph(&GraphQuery::job("etl", "nope")).is_none());
}

#[tokio::test]
async fn column_lineage_is_followed_both_ways() {
    let lineage = pipeline().await;
    let columns = lineage
        .graph(&GraphQuery::dataset("s3://lake", "staging/sales").columns())
        .unwrap();
    assert_eq!(
        ids(&columns),
        [
            "column:s3://lake:staging/sales:amount",
            "column:postgres://db:5432:shop.public.sales:price",
            "column:s3://lake:marts/daily_sales:revenue"
        ]
    );
    assert_eq!(columns.edges.len(), 2);
}

#[tokio::test]
async fn run_state_follows_event_time_and_terminal_events_win() {
    let lineage = Lineage::in_memory();
    let id = Uuid::now_v7();
    let job = Job::new("ns", "job");
    // Arrive out of order: COMPLETE first, then a late RUNNING and an OTHER.
    for e in [
        RunEvent::complete(id, job.clone()).at(at("2026-12-03T10:05:00Z")),
        RunEvent::start(id, job.clone()).at(at("2026-12-03T10:00:00Z")),
        RunEvent::running(id, job.clone()).at(at("2026-12-03T10:06:00Z")),
        RunEvent::new(EventType::Other, id, job.clone()).at(at("2026-12-03T10:07:00Z")),
    ] {
        lineage.ingest(event(e)).await.unwrap();
    }
    let run = lineage.run(id).unwrap();
    assert_eq!(run.summary.state, EventType::Complete);
    assert_eq!(run.summary.started, Some(at("2026-12-03T10:00:00Z")));
    assert_eq!(run.summary.ended, Some(at("2026-12-03T10:05:00Z")));
    let order: Vec<EventType> = run.events.iter().map(|e| e.event_type).collect();
    assert_eq!(
        order,
        [
            EventType::Start,
            EventType::Complete,
            EventType::Running,
            EventType::Other
        ]
    );
}

#[tokio::test]
async fn facets_merge_and_deleted_facets_go() {
    let lineage = Lineage::in_memory();
    let parent = Uuid::now_v7();
    let id = Uuid::now_v7();
    let job = Job::new("ns", "job").with(rustlineage::facets::Sql::new("select 1"));
    let start = RunEvent::start(id, job)
        .at(at("2026-12-03T10:00:00Z"))
        .input(Dataset::new("db", "t"));
    let mut start = start;
    start.run = Run::new(id).with(Parent::new(parent, "airflow", "dag"));
    lineage.ingest(event(start)).await.unwrap();
    assert!(lineage.job("ns", "job").unwrap().facets.contains_key("sql"));

    let mut deleted = Job::new("ns", "job");
    deleted
        .facets
        .insert("sql", serde_json::json!({"_deleted": true, "_producer": "https://example.com", "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/SQLJobFacet.json"}));
    lineage
        .ingest(event(
            RunEvent::complete(id, deleted).at(at("2026-12-03T10:01:00Z")),
        ))
        .await
        .unwrap();
    assert!(!lineage.job("ns", "job").unwrap().facets.contains_key("sql"));
    let run = lineage.run(id).unwrap();
    assert_eq!(run.parent, Some(parent));
    assert!(run.facets.contains_key("parent"));
    assert_eq!(run.inputs[0].name, "t");
}

async fn get(url: &str) -> (u16, Value) {
    let response = reqwest::get(url).await.unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn the_http_api_answers_with_percent_encoded_names() {
    let server = testing::serve(pipeline().await).await;
    let url = &server.url;
    let (status, dataset) = get(&format!(
        "{url}/api/v1/namespaces/s3%3A%2F%2Flake/datasets/marts%2Fdaily_sales"
    ))
    .await;
    assert_eq!(status, 200);
    assert_eq!(dataset["columns"]["revenue"][0]["field"], "amount");
    let (status, graph) = get(&format!(
        "{url}/api/v1/lineage?type=dataset&namespace=s3%3A%2F%2Flake&name=marts%2Fdaily_sales&direction=upstream&depth=1"
    ))
    .await;
    assert_eq!(status, 200);
    assert_eq!(graph["nodes"].as_array().unwrap().len(), 2);
    let (status, jobs) = get(&format!(
        "{url}/api/v1/namespaces/etl/jobs?limit=1&offset=1"
    ))
    .await;
    assert_eq!(
        (status, jobs["items"][0]["name"].as_str()),
        (200, Some("load"))
    );
    let (status, run) = get(&format!(
        "{url}/api/v1/runs/{}",
        jobs["items"][0]["latestRun"]["id"].as_str().unwrap()
    ))
    .await;
    assert_eq!((status, run["state"].as_str()), (200, Some("COMPLETE")));

    for (path, code) in [
        ("/api/v1/namespaces/etl/jobs/nope", 404),
        ("/api/v1/runs/not-a-uuid", 400),
        ("/api/v1/lineage?type=table&namespace=a&name=b", 400),
        ("/api/v1/namespaces/etl/jobs?limit=x", 400),
        ("/nowhere", 404),
    ] {
        let (status, body) = get(&format!("{url}{path}")).await;
        assert_eq!(status, code, "{path}");
        assert!(body["error"].is_string(), "{path}: {body}");
    }
}

#[tokio::test]
async fn events_page_after_a_sequence_number() {
    let server = testing::serve(pipeline().await).await;
    let (status, events) = get(&format!("{}/api/v1/events?after=1", server.url)).await;
    assert_eq!(status, 200);
    let events = events.as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["seq"], 2);
    assert_eq!(events[0]["event"]["job"]["name"], "model");
}

/// Read server-sent events until `count` `lineage` events arrived; return their ids.
async fn read_stream(url: String, count: usize, last_event_id: Option<&str>) -> Vec<String> {
    let mut request = reqwest::Client::new().get(url);
    if let Some(id) = last_event_id {
        request = request.header("last-event-id", id);
    }
    let mut response = request.send().await.unwrap();
    assert_eq!(
        response.headers()["content-type"].to_str().unwrap(),
        "text/event-stream"
    );
    let mut text = String::new();
    let mut ids = Vec::new();
    while ids.len() < count {
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), response.chunk())
            .await
            .expect("an event in time")
            .unwrap()
            .unwrap();
        text.push_str(&String::from_utf8_lossy(&chunk));
        ids = text
            .lines()
            .filter_map(|l| l.strip_prefix("id: ").or(l.strip_prefix("id:")))
            .map(str::to_owned)
            .collect();
    }
    ids
}

#[tokio::test]
async fn the_stream_resumes_and_then_follows_live() {
    let server = testing::serve(pipeline().await).await;
    let url = format!("{}/api/v1/stream", server.url);
    let reader = tokio::spawn(read_stream(url.clone(), 2, Some("1")));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    server
        .lineage
        .ingest(event(RunEvent::start(
            Uuid::now_v7(),
            Job::new("etl", "live"),
        )))
        .await
        .unwrap();
    assert_eq!(reader.await.unwrap(), ["2", "3"]);
    // `?after=` works like Last-Event-ID.
    assert_eq!(
        read_stream(format!("{url}?after=0"), 3, None).await,
        ["1", "2", "3"]
    );
}

#[tokio::test]
async fn the_openapi_document_describes_every_route() {
    let server = testing::server().await;
    let (status, doc) = get(&format!("{}/api/v1/openapi.json", server.url)).await;
    assert_eq!(status, 200);
    assert_eq!(doc["openapi"], "3.1.0");
    let paths: Vec<&String> = doc["paths"].as_object().unwrap().keys().collect();
    let source = include_str!("../src/server/http.rs");
    let routes: Vec<&str> = source
        .split(".route(")
        .skip(1)
        .map(|call| call.split('"').nth(1).unwrap())
        .collect();
    assert_eq!(routes.len(), paths.len(), "{routes:?} vs {paths:?}");
    for route in routes {
        assert!(
            paths.iter().any(|p| *p == route),
            "{route} is not in openapi.json"
        );
    }
}

fn hour(hour: u32) -> jiff::Timestamp {
    at(&format!("2026-12-03T{hour:02}:00:00Z"))
}

fn table(name: &str) -> Dataset {
    Dataset::new("db", name)
}

/// A run of `etl/job` at `hour` reading and writing the named tables.
fn run_of(event_type: EventType, hour_: u32, inputs: &[&str], outputs: &[&str]) -> RunEvent {
    let mut run = RunEvent::new(event_type, Uuid::now_v7(), Job::new("etl", "job")).at(hour(hour_));
    run.inputs = inputs.iter().map(|name| table(name)).collect();
    run.outputs = outputs.iter().map(|name| table(name)).collect();
    run
}

/// `etl/job`'s inputs and outputs, checked against what the datasets say about it.
fn edges(lineage: &Lineage) -> (Vec<String>, Vec<String>) {
    let job = lineage.job("etl", "job").unwrap().summary;
    for dataset in lineage.datasets("db", Page::default()).items {
        let detail = lineage.dataset(&dataset.namespace, &dataset.name).unwrap();
        let named = |refs: &[rustlineage::server::NodeRef]| refs.iter().any(|r| r.name == "job");
        let within =
            |refs: &[rustlineage::server::NodeRef]| refs.iter().any(|r| r.name == dataset.name);
        assert_eq!(named(&detail.summary.consumers), within(&job.inputs));
        assert_eq!(named(&detail.summary.producers), within(&job.outputs));
    }
    let names = |refs: Vec<rustlineage::server::NodeRef>| {
        refs.into_iter().map(|r| r.name).collect::<Vec<_>>()
    };
    (names(job.inputs), names(job.outputs))
}

fn named(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

#[tokio::test]
async fn a_completed_run_replaces_the_edges_of_earlier_ones() {
    use EventType::{Complete, Fail, Start};
    let lineage = Lineage::in_memory();
    let steps = [
        (Complete, 1, ["a", "b"], ["x"], vec!["a", "b"], vec!["x"]),
        // Not finished: what it names is added, nothing is dropped.
        (
            Start,
            2,
            ["b", "c"],
            ["y"],
            vec!["a", "b", "c"],
            vec!["x", "y"],
        ),
        (
            Fail,
            3,
            ["d", "d"],
            ["x"],
            vec!["a", "b", "c", "d"],
            vec!["x", "y"],
        ),
        (Complete, 4, ["c", "c"], ["y"], vec!["c"], vec!["y"]),
        // Older than the newest completed run: history, not the present.
        (Complete, 2, ["a", "b"], ["x"], vec!["c"], vec!["y"]),
    ];
    for (kind, hour, inputs, outputs, reads, writes) in steps {
        let run = run_of(kind, hour, &inputs, &outputs);
        lineage.ingest(event(run)).await.unwrap();
        let expected = (named(&reads), named(&writes));
        assert_eq!(edges(&lineage), expected, "after {kind:?} at {hour}");
    }
    // The graph shows that run, no more.
    let graph = lineage.graph(&GraphQuery::job("etl", "job")).unwrap();
    assert_eq!(ids(&graph).len(), 3, "{graph:?}");
}

#[tokio::test]
async fn a_completed_run_that_names_no_datasets_drops_nothing() {
    let lineage = Lineage::in_memory();
    for run in [
        run_of(EventType::Complete, 1, &["a"], &["x"]),
        run_of(EventType::Complete, 2, &[], &[]),
    ] {
        lineage.ingest(event(run)).await.unwrap();
    }
    assert_eq!(edges(&lineage), (named(&["a"]), named(&["x"])));
}

#[tokio::test]
async fn edges_outlive_the_runs_that_reported_them() {
    let limits = rustlineage::server::Limits {
        runs_per_job: 2,
        ..Default::default()
    };
    let lineage = Lineage::open_with(rustlineage::server::MemoryStore::new(), limits)
        .await
        .unwrap();
    lineage
        .ingest(event(run_of(EventType::Complete, 1, &["a"], &["x"])))
        .await
        .unwrap();
    for hour in 2..6 {
        let run = run_of(EventType::Fail, hour, &[], &[]);
        lineage.ingest(event(run)).await.unwrap();
    }
    assert_eq!(edges(&lineage), (named(&["a"]), named(&["x"])));
}

#[tokio::test]
async fn declared_edges_stay_whatever_runs_report() {
    let lineage = Lineage::in_memory();
    let declare = |hour_: u32, input: &str| -> Event {
        let mut declared = rustlineage::JobEvent::new(Job::new("etl", "job"));
        declared.event_time = hour(hour_);
        declared.inputs = vec![table(input)];
        declared.with_producer("https://example.com").into()
    };
    lineage.ingest(declare(1, "a")).await.unwrap();
    lineage.ingest(declare(2, "b")).await.unwrap();
    assert_eq!(
        edges(&lineage).0,
        named(&["b"]),
        "a declaration replaces the last"
    );
    let run = run_of(EventType::Complete, 3, &["c"], &["x"]);
    lineage.ingest(event(run)).await.unwrap();
    assert_eq!(edges(&lineage), (named(&["b", "c"]), named(&["x"])));
}

#[tokio::test]
async fn the_latest_run_is_the_one_that_began_last_not_the_one_that_arrived_last() {
    let lineage = Lineage::in_memory();
    let newest = run_of(EventType::Complete, 5, &["a"], &[]);
    let newest_id = newest.run.run_id;
    lineage.ingest(event(newest)).await.unwrap();
    let backfilled = run_of(EventType::Fail, 1, &["a"], &[]);
    lineage.ingest(event(backfilled)).await.unwrap();
    let job = lineage.job("etl", "job").unwrap();
    assert_eq!(job.runs[0].id, newest_id);
    let latest = job.summary.latest_run.unwrap();
    assert_eq!((latest.id, latest.state), (newest_id, EventType::Complete));
}

#[tokio::test]
async fn a_late_event_only_fills_in_missing_facets() {
    use rustlineage::facets::{JobType, SourceCodeLocation};
    let lineage = Lineage::in_memory();
    let with = |hour, job: Job| {
        let mut run = run_of(EventType::Complete, hour, &[], &[]);
        run.job = job;
        event(run)
    };
    let new = Job::new("etl", "job").with(JobType::batch("SPARK"));
    let old = Job::new("etl", "job")
        .with(JobType::batch("DBT"))
        .with(SourceCodeLocation::git("https://example.com/repo"));
    lineage.ingest(with(2, new)).await.unwrap();
    lineage.ingest(with(1, old)).await.unwrap();
    let facets = lineage.job("etl", "job").unwrap().facets;
    assert_eq!(facets["jobType"]["integration"], "SPARK");
    assert_eq!(facets["sourceCodeLocation"]["type"], "git");
}

#[tokio::test]
async fn a_run_id_used_by_two_jobs_damages_neither() {
    let lineage = Lineage::in_memory();
    let mine = run_of(EventType::Complete, 1, &["a"], &["x"]);
    let mut other = run_of(EventType::Complete, 2, &["b"], &["y"]);
    other.run = mine.run.clone();
    other.job = Job::new("etl", "other");
    lineage.ingest(event(mine)).await.unwrap();
    lineage.ingest(event(other)).await.unwrap();
    assert_eq!(edges(&lineage), (named(&["a"]), named(&["x"])));
    let other = lineage.job("etl", "other").unwrap().summary;
    assert_eq!(
        (&*other.inputs[0].name, &*other.outputs[0].name),
        ("b", "y")
    );
}

#[tokio::test]
async fn column_lineage_is_replaced_by_its_writer_and_goes_with_it() {
    let lineage = Lineage::in_memory();
    let columns = |field: &str, from: &str| {
        table("x").with(ColumnLineage::default().field(field, [InputField::new("db", from, "id")]))
    };
    let run = |job: &str, hour_: u32, output: Dataset| {
        event(
            RunEvent::complete(Uuid::now_v7(), Job::new("etl", job))
                .at(hour(hour_))
                .output(output),
        )
    };
    let fields = || {
        let columns = lineage.dataset("db", "x").unwrap().columns;
        columns.into_keys().collect::<Vec<_>>()
    };
    lineage
        .ingest(run("one", 1, columns("old", "a")))
        .await
        .unwrap();
    lineage
        .ingest(run("two", 2, columns("other", "b")))
        .await
        .unwrap();
    assert_eq!(fields(), ["old", "other"]);
    lineage
        .ingest(run("one", 3, columns("new", "a")))
        .await
        .unwrap();
    assert_eq!(
        fields(),
        ["new", "other"],
        "the writer's own report is replaced"
    );
    lineage.ingest(run("two", 4, table("y"))).await.unwrap();
    assert_eq!(fields(), ["new"], "the job no longer writes the dataset");
}

#[tokio::test]
async fn lineage_facets_give_edges_and_columns() {
    let lineage = Lineage::in_memory();
    let mut run = serde_json::to_value(event(run_of(EventType::Complete, 1, &[], &[]))).unwrap();
    run["job"]["facets"] = serde_json::json!({"lineage": {
        "_producer": "https://example.com",
        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/LineageFacet.json",
        "entries": [{
            "type": "DATASET", "namespace": "db", "name": "x",
            "inputs": [{"type": "DATASET", "namespace": "db", "name": "a"}],
            "fields": {"total": {"inputs": [
                {"type": "DATASET", "namespace": "db", "name": "b", "field": "price"}
            ]}}
        }]
    }});
    lineage
        .ingest_json(run.to_string().as_bytes())
        .await
        .unwrap();
    assert_eq!(edges(&lineage), (named(&["a", "b"]), named(&["x"])));
    let columns = lineage.dataset("db", "x").unwrap().columns;
    assert_eq!(columns["total"][0].name, "b");
    assert_eq!(columns["total"][0].field, "price");
}

#[tokio::test]
async fn a_stream_resumed_past_the_end_starts_over() {
    // The follower saw more events than the server, started again on an empty store, knows.
    let server = testing::serve(pipeline().await).await;
    let url = format!("{}/api/v1/stream", server.url);
    assert_eq!(read_stream(url, 2, Some("900")).await, ["1", "2"]);
}
