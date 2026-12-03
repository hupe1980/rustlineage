//! What the console needs from the server: its files with their headers under any prefix, search,
//! and run states on graph nodes.
#![cfg(feature = "server")]

use jiff::{Timestamp, ToSpan};
use rustlineage::server::{GraphQuery, Lineage};
use rustlineage::{Dataset, EventType, Job, RunEvent};
use uuid::Uuid;

async fn emit(
    lineage: &Lineage,
    kind: EventType,
    job: Job,
    outputs: Vec<Dataset>,
    minutes_ago: i64,
) {
    let mut event = RunEvent::new(kind, Uuid::now_v7(), job)
        .at(Timestamp::now() - minutes_ago.minutes())
        .with_producer("https://example.com");
    event.outputs = outputs;
    lineage.ingest(event.into()).await.unwrap();
}

/// Serve `app` on a free port.
#[cfg(feature = "client")]
async fn listen(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    url
}

#[cfg(feature = "client")]
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

#[tokio::test]
async fn search_ranks_exact_then_prefix_then_substring_then_recency() {
    let lineage = Lineage::in_memory();
    emit(
        &lineage,
        EventType::Complete,
        Job::new("etl", "old_orders_report"),
        vec![],
        50,
    )
    .await;
    emit(
        &lineage,
        EventType::Complete,
        Job::new("etl", "orders_daily"),
        vec![],
        40,
    )
    .await;
    emit(
        &lineage,
        EventType::Fail,
        Job::new("etl", "orders"),
        vec![Dataset::s3("lake", "raw/orders")],
        30,
    )
    .await;
    emit(
        &lineage,
        EventType::Complete,
        Job::new("etl", "new_orders_report"),
        vec![],
        10,
    )
    .await;
    emit(
        &lineage,
        EventType::Complete,
        Job::new("orders-team", "unrelated"),
        vec![],
        20,
    )
    .await;

    let hits = lineage.search("ORDERS", 20);
    let names: Vec<_> = hits.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "orders",            // exact
            "raw/orders",        // last segment, newer than…
            "orders_daily",      // …a prefix
            "new_orders_report", // in the name, newest first
            "old_orders_report",
            "unrelated", // only in its namespace
        ]
    );
    // Jobs carry their latest run state; datasets carry none.
    assert_eq!(hits[0].state, Some(EventType::Fail));
    assert_eq!(hits[1].state, None);
    assert!(hits.iter().all(|h| h.updated.is_some()));

    assert!(lineage.search("", 20).is_empty());
    assert!(lineage.search("   ", 20).is_empty());
    assert_eq!(lineage.search("orders", 2).len(), 2);
}

#[cfg(feature = "client")]
#[tokio::test]
async fn search_over_http_defaults_to_20_and_caps_the_limit() {
    use rustlineage::server::MAX_SEARCH_HITS;
    use serde_json::Value;

    let lineage = Lineage::in_memory();
    for i in 0..(MAX_SEARCH_HITS + 10) {
        emit(
            &lineage,
            EventType::Complete,
            Job::new("etl", format!("job_{i:03}")),
            vec![],
            1,
        )
        .await;
    }
    let url = listen(lineage.router()).await;
    let get = |query: &'static str| {
        let url = format!("{url}/api/v1/search?{query}");
        async move {
            reqwest::get(url)
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    assert_eq!(get("q=job").await["hits"].as_array().unwrap().len(), 20);
    assert_eq!(
        get("q=job&limit=100000").await["hits"]
            .as_array()
            .unwrap()
            .len(),
        MAX_SEARCH_HITS
    );
    let hit = &get("q=job_007").await["hits"][0];
    assert_eq!(hit["type"], "job");
    assert_eq!(hit["namespace"], "etl");
    assert_eq!(hit["state"], "COMPLETE");
    assert_eq!(get("q=").await["hits"], serde_json::json!([]));
    let bad = reqwest::get(format!("{url}/api/v1/search?q=a&limit=many"))
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
}

#[tokio::test]
async fn graph_job_nodes_carry_their_latest_run_state() {
    let lineage = Lineage::in_memory();
    let table = Dataset::s3("lake", "t");
    emit(
        &lineage,
        EventType::Complete,
        Job::new("etl", "load"),
        vec![table.clone()],
        20,
    )
    .await;
    emit(
        &lineage,
        EventType::Fail,
        Job::new("etl", "load"),
        vec![table],
        10,
    )
    .await;
    let graph = lineage
        .graph(&GraphQuery::dataset("s3://lake", "t"))
        .unwrap();
    let json = serde_json::to_value(&graph).unwrap();
    let node = |id: &str| {
        json["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["id"] == id)
            .cloned()
            .unwrap()
    };
    assert_eq!(node("job:etl:load")["state"], "FAIL");
    assert!(node("dataset:s3://lake:t").get("state").is_none());
}

#[cfg(all(feature = "ui", feature = "client"))]
mod console {
    use super::*;
    use rustlineage::server::ui::CONTENT_SECURITY_POLICY;

    #[tokio::test]
    async fn the_console_is_served_with_its_policy_under_any_prefix() {
        let lineage = Lineage::in_memory();
        let app = axum::Router::new().nest("/lineage", lineage.router());
        let url = listen(app).await;
        let http = client();

        // `ui` without the slash: a relative redirect that keeps the prefix.
        let response = http.get(format!("{url}/lineage/ui")).send().await.unwrap();
        assert_eq!(response.status(), 308);
        assert_eq!(response.headers()["location"], "ui/");

        let response = http.get(format!("{url}/lineage/ui/")).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let headers = response.headers().clone();
        assert_eq!(headers["content-security-policy"], CONTENT_SECURITY_POLICY);
        assert!(CONTENT_SECURITY_POLICY.contains("frame-ancestors 'none'"));
        assert!(CONTENT_SECURITY_POLICY.contains("connect-src 'self'"));
        assert_eq!(headers["x-content-type-options"], "nosniff");
        assert_eq!(headers["referrer-policy"], "no-referrer");
        assert_eq!(headers["cache-control"], "no-cache");
        assert_eq!(headers["content-type"], "text/html; charset=utf-8");
        let page = response.text().await.unwrap();

        if page.contains("The console is not built") {
            // A build without `ui/dist`: the page says how to build it and links the API, relatively.
            assert!(page.contains("just ui"));
            assert!(page.contains("href=\"../api/v1/openapi.json\""));
        } else {
            // Every file the page names is served, hashed and cacheable for good, and relative.
            let files: Vec<&str> = page
                .split(['"', '\''])
                .filter(|s| s.starts_with("./") && s.len() > 2)
                .map(|s| &s[2..])
                .collect();
            assert!(files.iter().any(|f| f.ends_with(".js")), "{page}");
            for file in files {
                let response = http
                    .get(format!("{url}/lineage/ui/{file}"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), 200, "{file}");
                assert_eq!(response.headers()["x-content-type-options"], "nosniff");
                if file != "favicon.svg" {
                    assert!(
                        response.headers()["cache-control"]
                            .to_str()
                            .unwrap()
                            .contains("immutable"),
                        "{file}"
                    );
                }
            }
        }

        // The API is for this origin and for clients that are not browsers: no CORS.
        let api = http
            .get(format!("{url}/lineage/api/v1/namespaces"))
            .header("origin", "https://evil.example")
            .send()
            .await
            .unwrap();
        assert_eq!(api.status(), 200);
        assert!(api.headers().get("access-control-allow-origin").is_none());

        for missing in ["nope.js", "..%2FCargo.toml", "a/b.js", "%2e%2e"] {
            let response = http
                .get(format!("{url}/lineage/ui/{missing}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 404, "{missing}");
        }
    }

    #[test]
    fn only_the_console_files_are_console_files() {
        use rustlineage::server::ui::is_console_file;
        for path in ["/ui", "/ui/", "/ui/app-1a2b.js", "/ui/index.html"] {
            assert!(is_console_file(path), "{path}");
        }
        for path in [
            "/",
            "/uix",
            "/ui/a/b",
            "/api/v1/namespaces",
            "/api/v1/stream",
            "/x/ui/a.js",
        ] {
            assert!(!is_console_file(path), "{path}");
        }
    }
}
