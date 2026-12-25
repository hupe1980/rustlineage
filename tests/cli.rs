//! The `rustlineage` binary: serve with a token, tail, check.
#![cfg(feature = "cli")]

use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStderr, ChildStdout, Command};

const BIN: &str = env!("CARGO_BIN_EXE_rustlineage");

fn event(name: &str) -> String {
    serde_json::json!({
        "eventType": "COMPLETE",
        "eventTime": "2026-12-03T10:00:00Z",
        "run": {"runId": uuid::Uuid::now_v7()},
        "job": {"namespace": "analytics", "name": name},
        "producer": "https://example.com",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
    })
    .to_string()
}

async fn next_line<R: tokio::io::AsyncBufRead + Unpin>(lines: &mut Lines<R>) -> String {
    tokio::time::timeout(Duration::from_secs(10), lines.next_line())
        .await
        .expect("a line in time")
        .unwrap()
        .expect("the process is still running")
}

/// Start `serve` on a free port; return the process, its URL and its log.
async fn serve(args: &[&str]) -> (Child, String, Lines<BufReader<ChildStderr>>) {
    let mut child = Command::new(BIN)
        .args(["serve", "--addr", "127.0.0.1:0"])
        .args(args)
        .env_remove("RUSTLINEAGE_TOKEN")
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
    let first = next_line(&mut log).await;
    let url = first
        .split_whitespace()
        .find(|w| w.starts_with("http://"))
        .unwrap_or_else(|| panic!("no URL in {first:?}"))
        .trim_end_matches(|c: char| !c.is_ascii_digit())
        .to_owned();
    (child, url, log)
}

async fn status(url: &str, token: Option<&str>) -> u16 {
    let mut request = reqwest::Client::new().get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    request.send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn serve_requires_the_token_except_for_liveness_and_the_console_files() {
    let (mut server, url, log) = serve(&["--token", "s3cret"]).await;
    assert_eq!(status(&format!("{url}/healthz"), None).await, 200);
    // The console's files hold no data; everything it shows comes through the API, with the token.
    assert_eq!(status(&format!("{url}/ui/"), None).await, 200);
    assert_eq!(status(&format!("{url}/"), None).await, 200); // → ui/
    for path in [
        "/api/v1/stream",
        "/api/v1/search?q=a",
        "/ui/x/../../api/v1/namespaces",
        "/ui/%2e%2e/api/v1/namespaces",
    ] {
        let code = status(&format!("{url}{path}"), None).await;
        assert!(code == 401 || code == 404, "{path}: {code}");
    }
    assert_eq!(status(&format!("{url}/api/v1/namespaces"), None).await, 401);
    assert_eq!(
        status(&format!("{url}/api/v1/namespaces"), Some("wrong")).await,
        401
    );
    assert_eq!(
        status(&format!("{url}/api/v1/namespaces"), Some("s3cret")).await,
        200
    );
    let posted = reqwest::Client::new()
        .post(format!("{url}/api/v1/lineage"))
        .bearer_auth("s3cret")
        .header("content-type", "application/json")
        .body(event("job"))
        .send()
        .await
        .unwrap();
    assert_eq!(posted.status(), 201);

    server.start_kill().unwrap();
    let mut rest = String::new();
    let mut log = log.into_inner();
    tokio::io::AsyncReadExt::read_to_string(&mut log, &mut rest)
        .await
        .unwrap();
    assert!(!rest.contains("s3cret"), "{rest}");
}

#[tokio::test]
async fn serve_keeps_events_in_the_store_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("lineage.jsonl");
    let store = store.to_str().unwrap();
    {
        let (_server, url, _log) = serve(&["--store", store]).await;
        let response = reqwest::Client::new()
            .post(format!("{url}/api/v1/lineage"))
            .header("content-type", "application/json")
            .body(event("kept"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
    }
    let (_server, url, mut log) = serve(&["--store", store]).await;
    assert!(next_line(&mut log).await.contains("1 job,"));
    assert_eq!(
        status(
            &format!("{url}/api/v1/namespaces/analytics/jobs/kept"),
            None
        )
        .await,
        200
    );
}

#[tokio::test]
async fn tail_prints_each_event_escaped() {
    let (_server, url, _log) = serve(&[]).await;
    let mut tail = Command::new(BIN)
        .args(["tail", "--url", &url])
        .env_remove("RUSTLINEAGE_TOKEN")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut out: Lines<BufReader<ChildStdout>> =
        BufReader::new(tail.stdout.take().unwrap()).lines();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let response = reqwest::Client::new()
        .post(format!("{url}/api/v1/lineage"))
        .header("content-type", "application/json")
        .body(event("evil\u{1b}[2J\nname"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let line = next_line(&mut out).await;
    assert!(line.contains("COMPLETE"), "{line:?}");
    assert!(line.contains("analytics/evil\\u{1b}[2J\\nname"), "{line:?}");
    assert!(!line.contains('\u{1b}'), "{line:?}");
}

async fn check(args: &[&str], stdin: Option<&str>) -> (i32, String) {
    let mut child = Command::new(BIN)
        .arg("check")
        .args(args)
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input
        .write_all(stdin.unwrap_or("").as_bytes())
        .await
        .unwrap();
    drop(input);
    let output = child.wait_with_output().await.unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned()
        + &String::from_utf8_lossy(&output.stderr);
    (output.status.code().unwrap(), text)
}

#[tokio::test]
async fn check_reports_every_problem_with_its_path() {
    let dir = tempfile::tempdir().unwrap();
    let good = dir.path().join("good.jsonl");
    std::fs::write(&good, format!("{}\n\n{}\n", event("a"), event("b"))).unwrap();
    let (code, out) = check(&[good.to_str().unwrap()], None).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("2 valid, 0 invalid"), "{out}");

    let bad = event("\u{7}bell").replace("https://example.com", "nope");
    let (code, out) = check(&[], Some(&bad)).await;
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("producer"), "{out}");
    assert!(out.contains("\\u{7}bell"), "{out}");
    assert!(!out.contains('\u{7}'), "{out}");

    let (code, out) = check(&[], Some("[1]")).await;
    assert_eq!(code, 1);
    assert!(out.contains("stdin[0]  not an OpenLineage event"), "{out}");
    let (code, out) = check(&[], Some("")).await;
    assert_eq!(code, 1);
    assert!(out.contains("no events found"), "{out}");
}

#[tokio::test]
async fn serve_demo_has_data_and_points_at_the_console() {
    let (_server, url, mut log) = serve(&["--demo"]).await;
    let mut banner = String::new();
    for _ in 0..3 {
        banner.push_str(&next_line(&mut log).await);
        banner.push('\n');
    }
    assert!(banner.contains(&format!("console:  {url}/ui/")), "{banner}");
    assert!(
        banner.contains(&format!("OPENLINEAGE_URL={url}")),
        "{banner}"
    );

    let root = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .get(format!("{url}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(root.status(), 307);
    assert_eq!(root.headers()["location"], "/ui/");

    let namespaces: serde_json::Value = reqwest::get(format!("{url}/api/v1/namespaces"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<_> = namespaces["namespaces"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(names.contains(&"shop".to_owned()), "{names:?}");
    let job: serde_json::Value =
        reqwest::get(format!("{url}/api/v1/namespaces/shop/jobs/customer_ltv"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    // The story the demo tells: today's run of one mart failed, after a week of runs.
    assert_eq!(job["latestRun"]["state"], "FAIL");
    assert_eq!(job["runs"].as_array().unwrap().len(), 7);
}

#[tokio::test]
async fn serve_demo_refuses_a_store() {
    let output = Command::new(BIN)
        .args(["serve", "--demo", "--store", "x.jsonl"])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--store"));
}

/// raw → load → clean → report, one event per job, as a file.
fn pipeline() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let step = |job: &str, input: &str, output: &str| {
        let mut event: serde_json::Value = serde_json::from_str(&event(job)).unwrap();
        event["inputs"] = serde_json::json!([{"namespace": "db", "name": input}]);
        event["outputs"] = serde_json::json!([{"namespace": "db", "name": output, "facets": {
            "columnLineage": {
                "_producer": "https://example.com",
                "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                "fields": {"id": {"inputFields": [{"namespace": "db", "name": input, "field": "id"}]}}
            }
        }}]);
        event.to_string()
    };
    let lines = [
        step("load", "raw", "clean"),
        "not json".to_owned(),
        step("report", "clean", "sales_report"),
    ];
    // No line break at the end: the command must not add one.
    std::fs::write(&path, lines.join("\n")).unwrap();
    (dir, path)
}

async fn graph(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(BIN)
        .arg("graph")
        .args(args)
        .env_remove("RUSTLINEAGE_TOKEN")
        .env_remove("OPENLINEAGE_URL")
        .output()
        .await
        .unwrap();
    (
        output.status.success(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[tokio::test]
async fn graph_shows_a_file_and_leaves_it_alone() {
    let (_dir, path) = pipeline();
    let file = path.to_str().unwrap();
    let before = std::fs::read(&path).unwrap();
    let (ok, out, log) = graph(&["clean", "--file", file]).await;
    assert!(ok, "{log}");
    assert_eq!(
        out,
        "clean  dataset in db\n\
         upstream\n\
         └─ load  job in analytics  COMPLETE\n   \
            └─ raw  dataset in db\n\
         downstream\n\
         └─ report  job in analytics  COMPLETE\n   \
            └─ sales_report  dataset in db\n"
    );
    assert!(log.contains("skipping"), "the bad line is reported: {log}");

    let (_, out, _) = graph(&[
        "raw",
        "--file",
        file,
        "--direction",
        "downstream",
        "--depth",
        "1",
    ])
    .await;
    assert!(out.contains("load") && !out.contains("clean"), "{out}");
    let (_, out, _) = graph(&["clean", "--file", file, "--columns"]).await;
    assert!(out.contains("clean.id") && out.contains("raw.id"), "{out}");
    let (_, out, _) = graph(&[
        "load", "--file", file, "--format", "mermaid", "--depth", "1",
    ])
    .await;
    assert!(out.starts_with("flowchart LR\n  n0[\"load\"]\n"), "{out}");
    let (_, out, _) = graph(&["load", "--file", file, "--format", "json"]).await;
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(json["nodes"][0]["name"], "load");
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
async fn graph_says_what_a_name_could_mean() {
    let (_dir, path) = pipeline();
    let file = path.to_str().unwrap();
    // Two contain it: neither is guessed.
    let (ok, out, log) = graph(&["report", "--file", file, "--type", "dataset"]).await;
    assert!(
        ok && out.contains("sales_report"),
        "the only dataset: {log}"
    );
    let (ok, out, log) = graph(&["a", "--file", file]).await;
    assert!(!ok && out.is_empty());
    assert!(
        log.contains("--namespace") && log.contains("sales_report"),
        "{log}"
    );
    let (ok, _, log) = graph(&["nowhere", "--file", file]).await;
    assert!(!ok && log.contains("nowhere"), "{log}");
    let (ok, _, log) = graph(&["load", "--file", file, "--columns"]).await;
    assert!(!ok && log.contains("dataset"), "{log}");
    let (ok, _, log) = graph(&["load", "--file", "/nowhere.jsonl"]).await;
    assert!(!ok && log.contains("/nowhere.jsonl"), "{log}");
}

#[tokio::test]
async fn graph_asks_a_server() {
    let (_dir, path) = pipeline();
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, text.replace("not json\n", "")).unwrap();
    let (_server, url, _log) =
        serve(&["--token", "s3cret", "--store", path.to_str().unwrap()]).await;
    let (ok, _, log) = graph(&["clean", "--url", &url]).await;
    assert!(!ok && log.contains("--token"), "{log}");
    let (ok, out, log) = graph(&["clean", "--url", &url, "--token", "s3cret"]).await;
    assert!(
        ok && out.contains("raw") && out.contains("sales_report"),
        "{out}{log}"
    );
}
