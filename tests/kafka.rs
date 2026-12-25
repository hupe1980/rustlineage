//! Kafka: an in-process broker in every `cargo test`, and a real one when
//! `RUSTLINEAGE_TEST_KAFKA` names it (CI starts one).
#![cfg(feature = "kafka")]

use krafka::Kafka;
use krafka::consumer::AutoOffsetReset;
use krafka::testing::FakeBroker;
use rustlineage::{Client, Event, KafkaTransport, Transport};
use std::time::{Duration, Instant};

/// A parent and a child run: four events, all keyed by the root job.
async fn emit_tree(client: &Client) {
    let parent = client.run("ns", "dag").start().await.unwrap();
    let child = client
        .run("ns", "task")
        .parent(&parent)
        .start()
        .await
        .unwrap();
    child.complete().await.unwrap();
    parent.complete().await.unwrap();
}

#[tokio::test]
async fn events_are_produced_with_the_python_message_keys() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("lineage", 1);
    let kafka = KafkaTransport::builder(broker.bootstrap_servers(), "lineage")
        .property("acks", "all")
        .property("linger.ms", "1")
        .property("compression.type", "gzip")
        .build()
        .unwrap();
    let client = Client::builder().transport(kafka).build().unwrap();
    emit_tree(&client).await;

    let records = broker.all_records("lineage").unwrap();
    let keys: Vec<&str> = records.iter().map(|r| r.key_str().unwrap()).collect();
    assert_eq!(keys, ["run:ns/dag"; 4]);
    for record in &records {
        let event: Event = serde_json::from_slice(record.value.as_deref().unwrap()).unwrap();
        assert!(matches!(event, Event::Run(_)));
    }
}

#[tokio::test]
async fn a_fixed_message_key_is_used_for_every_event() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("lineage", 1);
    let kafka = KafkaTransport::builder(broker.bootstrap_servers(), "lineage")
        .message_key("all-mine")
        .build()
        .unwrap();
    let client = Client::builder().transport(kafka).build().unwrap();
    client
        .run("ns", "job")
        .start()
        .await
        .unwrap()
        .complete()
        .await
        .unwrap();
    let records = broker.all_records("lineage").unwrap();
    assert!(records.iter().all(|r| r.key_str() == Some("all-mine")));
}

#[tokio::test]
async fn a_refused_login_is_not_retried_and_a_broker_that_is_away_is() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("lineage", 1);
    broker.require_sasl_plain("svc", "right");
    let event = Event::from(
        rustlineage::RunEvent::start(uuid::Uuid::now_v7(), rustlineage::Job::new("ns", "job"))
            .with_producer("https://example.com"),
    );
    let transport = |servers: &str, password: &str| {
        KafkaTransport::builder(servers, "lineage")
            .property("security.protocol", "SASL_PLAINTEXT")
            .property("sasl.mechanism", "PLAIN")
            .property("sasl.username", "svc")
            .property("sasl.password", password)
            .property("socket.connection.setup.timeout.ms", "500")
            .build()
            .unwrap()
    };
    let servers = broker.bootstrap_servers();
    transport(&servers, "right").send(&event).await.unwrap();
    let error = transport(&servers, "wr0ng").send(&event).await.unwrap_err();
    assert!(!error.is_retryable(), "{error}");
    assert!(!error.to_string().contains("wr0ng"), "{error}");
    let error = transport("127.0.0.1:1", "right")
        .send(&event)
        .await
        .unwrap_err();
    assert!(error.is_retryable(), "{error}");
}

#[tokio::test]
async fn a_real_broker_creates_the_topic_on_first_use() {
    let Ok(brokers) = std::env::var("RUSTLINEAGE_TEST_KAFKA") else {
        eprintln!("skipped: set RUSTLINEAGE_TEST_KAFKA=host:port to run against a broker");
        return;
    };
    let topic = format!("openlineage-test-{}", uuid::Uuid::now_v7());
    let client = Client::builder()
        .transport(KafkaTransport::builder(&brokers, &topic).build().unwrap())
        .build()
        .unwrap();
    emit_tree(&client).await;

    let kafka = Kafka::builder(brokers.as_str()).connect().await.unwrap();
    let consumer = kafka
        .consumer(format!("{topic}-reader"))
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe([topic.as_str()]).await.unwrap();
    let mut keys = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while keys.len() < 4 && Instant::now() < deadline {
        for record in consumer
            .poll(Duration::from_millis(500))
            .await
            .unwrap_or_default()
        {
            keys.push(record.key_str().unwrap().to_owned());
        }
    }
    assert_eq!(keys, ["run:ns/dag"; 4]);
}
