//! Server: ingest one event, one synced to disk, 1,000 synced as a batch, replay 10,000 from a file.
#![allow(missing_docs)]

use criterion::{Criterion, criterion_group, criterion_main};
use rustlineage::server::{Durability, JsonlStore, Lineage};
use rustlineage::{Dataset, Job, RunEvent};
use uuid::Uuid;

fn event(i: usize) -> Vec<u8> {
    let event = RunEvent::complete(Uuid::now_v7(), Job::new("etl", format!("job_{}", i % 50)))
        .input(Dataset::postgres(
            "db:5432",
            format!("shop.public.t{}", i % 70),
        ))
        .output(Dataset::s3("lake", format!("marts/m{}", i % 30)))
        .with_producer("https://example.com");
    serde_json::to_vec(&event).unwrap()
}

fn server(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let lineage = Lineage::in_memory();
    let mut i = 0;
    c.bench_function("ingest", |b| {
        b.iter(|| {
            i += 1;
            runtime.block_on(lineage.ingest_json(&event(i))).unwrap()
        })
    });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lineage.jsonl");
    let lines: Vec<u8> = (0..10_000)
        .flat_map(|i| {
            let mut line = event(i);
            line.push(b'\n');
            line
        })
        .collect();
    std::fs::write(&path, lines).unwrap();
    let synced = JsonlStore::open(dir.path().join("synced.jsonl"))
        .unwrap()
        .durability(Durability::Sync);
    let synced = runtime.block_on(Lineage::open(synced)).unwrap();
    let mut group = c.benchmark_group("synced");
    group.sample_size(20);
    group.bench_function("1 event", |b| {
        b.iter(|| {
            i += 1;
            runtime.block_on(synced.ingest_json(&event(i))).unwrap()
        })
    });
    group.bench_function("batch of 1,000", |b| {
        b.iter(|| {
            i += 1_000;
            let events: Vec<_> = (i..i + 1_000)
                .map(|i| String::from_utf8(event(i)).unwrap())
                .collect();
            let batch = format!("[{}]", events.join(","));
            runtime
                .block_on(synced.ingest_batch(batch.as_bytes()))
                .unwrap()
        })
    });
    group.finish();

    let mut group = c.benchmark_group("replay");
    group.sample_size(10);
    group.bench_function("10k events", |b| {
        b.iter(|| {
            runtime
                .block_on(Lineage::open(JsonlStore::open(&path).unwrap()))
                .unwrap()
        })
    });
    group.finish();
}

criterion_group!(benches, server);
criterion_main!(benches);
