//! What one event costs: building, validating, serialising, and a full emit through the client.
#![allow(missing_docs)]

use criterion::{Criterion, criterion_group, criterion_main};
use rustlineage::facets::{ColumnLineage, Schema, Sql};
use rustlineage::{Client, Dataset, Event, Job, RunEvent, Transport};
use std::hint::black_box;
use uuid::Uuid;

fn event() -> Event {
    let schema = Schema::from_fields((0..50).map(|i| (format!("col_{i}"), "VARCHAR")));
    let lineage = ColumnLineage::default();
    RunEvent::complete(
        Uuid::now_v7(),
        Job::new("bench", "job").with(Sql::new("insert into t select * from s")),
    )
    .input(Dataset::postgres("db:5432", "shop.public.sales").with(schema.clone()))
    .output(Dataset::s3("lake", "agg/sales").with(schema).with(lineage))
    .with_producer("https://example.test/bench")
    .into()
}

#[derive(Debug)]
struct Discard;

#[async_trait::async_trait]
impl Transport for Discard {
    async fn send(&self, event: &Event) -> rustlineage::Result<()> {
        black_box(serde_json::to_vec(event).expect("serialises"));
        Ok(())
    }
}

fn bench(c: &mut Criterion) {
    let event = event();
    c.bench_function("validate", |b| {
        b.iter(|| black_box(&event).validate().unwrap())
    });
    c.bench_function("serialise", |b| {
        b.iter(|| serde_json::to_vec(black_box(&event)).unwrap())
    });
    let json = serde_json::to_vec(&event).unwrap();
    c.bench_function("parse", |b| {
        b.iter(|| serde_json::from_slice::<Event>(black_box(&json)).unwrap())
    });

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = Client::builder().transport(Discard).build().unwrap();
    c.bench_function("emit", |b| {
        b.iter(|| runtime.block_on(client.emit(event.clone())).unwrap())
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
