//! Embedding: the router mounts under a prefix in a host's own app.
#![cfg(all(feature = "server", feature = "testing"))]

use rustlineage::server::Lineage;
use rustlineage::{Client, Dataset};

#[tokio::test]
async fn the_router_mounts_under_a_prefix() {
    // The five lines of the README.
    let lineage = Lineage::in_memory();
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "my service" }))
        .nest("/lineage", lineage.router());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });

    // Like Python's urljoin: the trailing slash keeps the prefix.
    let client = Client::builder()
        .url(format!("{url}/lineage/"))
        .build()
        .unwrap();
    client
        .run("ns", "job")
        .output(Dataset::new("db", "table"))
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();

    let namespaces: serde_json::Value = reqwest::get(format!("{url}/lineage/api/v1/namespaces"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(namespaces["namespaces"][1]["name"], "ns");
    assert_eq!(
        reqwest::get(&url).await.unwrap().text().await.unwrap(),
        "my service"
    );
    assert_eq!(lineage.job("ns", "job").unwrap().runs.len(), 1);
}

#[tokio::test]
async fn subscribers_see_every_ingested_event() {
    let lineage = Lineage::in_memory();
    let mut live = lineage.subscribe();
    let server = rustlineage::testing::serve(lineage).await;
    let client = Client::builder().url(&server.url).build().unwrap();
    let run = client.run("ns", "job").start().await.unwrap();
    let event = live.recv().await.unwrap();
    assert_eq!(event.seq, 1);
    assert!(event.json.contains(r#""eventType":"START""#));
    run.complete().await.unwrap();
    assert_eq!(live.recv().await.unwrap().seq, 2);
}
