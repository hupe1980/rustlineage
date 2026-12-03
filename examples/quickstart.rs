//! Report one run to a lineage backend.
//!
//! ```sh
//! docker run -p 5000:5000 marquezproject/marquez   # or any OpenLineage backend
//! OPENLINEAGE_URL=http://localhost:5000 cargo run --example quickstart
//! ```
//!
//! Without `OPENLINEAGE_URL` (or an `openlineage.yml`) the events are printed instead.

use rustlineage::facets::{Schema, Sql};
use rustlineage::{Client, Dataset};
use std::time::Duration;

#[tokio::main]
async fn main() -> rustlineage::Result<()> {
    let client = Client::from_env()?;

    let run = client
        .run("analytics", "daily_sales")
        .input(Dataset::postgres("db:5432", "shop.public.orders"))
        .job_facet(Sql::new(
            "INSERT INTO daily_sales SELECT day, sum(total) FROM orders GROUP BY day",
        ))
        .start()
        .await?;

    // … the actual work …

    let mut run = run;
    run.output(
        Dataset::s3("lake", "marts/daily_sales")
            .with(Schema::from_fields([("day", "DATE"), ("total", "DECIMAL")])),
    );
    run.complete().await?;

    client.shutdown(Duration::from_secs(5)).await;
    Ok(())
}
