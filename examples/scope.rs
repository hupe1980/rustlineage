//! `scope`: START before the work, COMPLETE or FAIL after it, the work's result untouched.
//!
//! ```sh
//! cargo run --example scope
//! ```

use rustlineage::{Client, Dataset};

#[derive(Debug, thiserror::Error)]
#[error("the warehouse rejected the load")]
struct LoadError;

async fn load(rows: u64) -> Result<u64, LoadError> {
    if rows > 1_000 {
        Err(LoadError)
    } else {
        Ok(rows)
    }
}

#[tokio::main]
async fn main() {
    let client = Client::builder().build().expect("console client"); // prints events

    let loaded = client
        .run("warehouse", "load_orders")
        .input(Dataset::new("s3://landing", "orders/2026-12-02.parquet"))
        .output(Dataset::new("postgres://db:5432", "shop.public.orders"))
        .scope(async |_run| load(500).await)
        .await;
    println!("→ {loaded:?}");

    // A failing body emits FAIL with the error message; the error comes back unchanged.
    let failed = client
        .run("warehouse", "load_orders")
        .scope(async |_run| load(5_000).await)
        .await;
    println!("→ {failed:?}");
}
