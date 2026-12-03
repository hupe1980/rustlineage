//! Kafka: an in-process broker in every `cargo test`, and a real one when
//! `RUSTLINEAGE_TEST_KAFKA` names it (CI starts one).
#![cfg(feature = "kafka")]

use krafka::Kafka;
use krafka::consumer::AutoOffsetReset;
use krafka::testing::FakeBroker;
use rustlineage::{Client, Event, KafkaTransport};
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
    let kafka = KafkaTransport::new(broker.bootstrap_servers(), "lineage").property("acks", "all");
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
    let kafka = KafkaTransport::new(broker.bootstrap_servers(), "lineage").message_key("all-mine");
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
async fn a_real_broker_creates_the_topic_on_first_use() {
    let Ok(brokers) = std::env::var("RUSTLINEAGE_TEST_KAFKA") else {
        eprintln!("skipped: set RUSTLINEAGE_TEST_KAFKA=host:port to run against a broker");
        return;
    };
    let topic = format!("openlineage-test-{}", uuid::Uuid::now_v7());
    let client = Client::builder()
        .transport(KafkaTransport::new(&brokers, &topic))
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
