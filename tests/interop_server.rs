//! Events from the Python and Java clients are accepted as they are.
#![cfg(all(feature = "server", feature = "testing"))]

#[tokio::test]
async fn the_interop_corpus_is_accepted_event_for_event() {
    let server = rustlineage::testing::server().await;
    let http = reqwest::Client::new();
    let mut files: Vec<_> = std::fs::read_dir("tests/interop_corpus")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    assert!(files.len() >= 9);
    for file in &files {
        let body = std::fs::read(file).unwrap();
        let response = http
            .post(format!("{}/api/v1/lineage", server.url))
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let answer = response.text().await.unwrap();
        assert!(
            matches!(status, 200 | 201),
            "{}: {status} {answer}",
            file.display()
        );
        // What was stored is what was sent, as JSON.
        if status == 201 {
            let stored = server.lineage.events(0, 1_000).last().unwrap().json.clone();
            let sent: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&stored).unwrap(),
                sent
            );
        }
    }
}
