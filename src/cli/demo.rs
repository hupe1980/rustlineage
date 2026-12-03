//! `rustlineage serve --demo`: a small shop pipeline, so the console has something to show.
//!
//! Postgres tables are extracted to a lake, staged, and turned into two marts that a dashboard
//! reads. A week of daily runs with column lineage; one mart's latest run failed, the dashboard's
//! refresh is still running.

use jiff::{Span, Timestamp, ToSpan};
use rustlineage::facets::{
    ColumnLineage, ErrorMessage, InputField, JobDocumentation, JobType, NominalTime, Parent,
    Schema, SchemaField, SourceCodeLocation, Sql,
};
use rustlineage::server::Lineage;
use rustlineage::{Dataset, EventType, Job, RunEvent};
use uuid::Uuid;

const PRODUCER: &str = "https://github.com/hupe1980/rustlineage/tree/main/src/cli/demo.rs";
const DB: &str = "shop-db:5432";
const ETL: &str = "shop";

fn field(name: &str, kind: &str, description: &str) -> SchemaField {
    SchemaField {
        description: Some(description.into()),
        ..SchemaField::new(name, kind)
    }
}

fn schema(fields: &[(&str, &str, &str)]) -> Schema {
    Schema {
        fields: fields.iter().map(|(n, k, d)| field(n, k, d)).collect(),
    }
}

fn orders() -> Dataset {
    Dataset::postgres(DB, "shop.public.orders").with(schema(&[
        ("id", "BIGINT", "Order id"),
        ("customer_id", "BIGINT", "Who ordered"),
        ("amount", "NUMERIC(12,2)", "Order total in EUR"),
        ("created_at", "TIMESTAMPTZ", "When the order was placed"),
    ]))
}

fn customers() -> Dataset {
    Dataset::postgres(DB, "shop.public.customers").with(schema(&[
        ("id", "BIGINT", "Customer id"),
        ("region", "TEXT", "Sales region"),
        ("signed_up", "DATE", "First order date"),
    ]))
}

fn lake(name: &str) -> Dataset {
    Dataset::s3("shop-lake", name)
}

fn col(dataset: &Dataset, field: &str) -> InputField {
    InputField::new(&dataset.namespace, &dataset.name, field)
}

/// One job and the datasets it reads and writes.
struct Step {
    job: Job,
    inputs: Vec<Dataset>,
    outputs: Vec<Dataset>,
    minutes: i64,
}

fn job(name: &str, kind: &str, sql: &str, doc: &str, path: &str) -> Job {
    Job::new(ETL, name)
        .with(Sql::new(sql))
        .with(JobType::batch(kind))
        .with(JobDocumentation::new(doc))
        .with(SourceCodeLocation {
            path: Some(path.into()),
            ..SourceCodeLocation::git(format!("https://github.com/acme/shop-etl/blob/main/{path}"))
        })
}

fn steps() -> Vec<Step> {
    let raw_orders = lake("raw/orders").with(schema(&[
        ("id", "BIGINT", "Order id"),
        ("customer_id", "BIGINT", "Who ordered"),
        ("amount", "DECIMAL(12,2)", "Order total in EUR"),
        ("created_at", "TIMESTAMP", "When the order was placed"),
    ]));
    let raw_customers = lake("raw/customers").with(schema(&[
        ("id", "BIGINT", "Customer id"),
        ("region", "STRING", "Sales region"),
    ]));
    let stg_orders = lake("staging/orders")
        .with(schema(&[
            ("order_id", "BIGINT", "Order id"),
            ("customer_id", "BIGINT", "Who ordered"),
            (
                "amount_eur",
                "DECIMAL(12,2)",
                "Order total in EUR, refunds removed",
            ),
            ("order_day", "DATE", "Day the order was placed (UTC)"),
        ]))
        .with(
            ColumnLineage::default()
                .field("order_id", [col(&raw_orders, "id")])
                .field("customer_id", [col(&raw_orders, "customer_id")])
                .field("amount_eur", [col(&raw_orders, "amount")])
                .field("order_day", [col(&raw_orders, "created_at")]),
        );
    let daily = lake("marts/daily_revenue")
        .with(schema(&[
            ("day", "DATE", "Order day"),
            ("region", "STRING", "Sales region"),
            ("revenue_eur", "DECIMAL(14,2)", "Revenue of the day"),
            ("orders", "BIGINT", "Number of orders"),
        ]))
        .with(
            ColumnLineage::default()
                .field("day", [col(&stg_orders, "order_day")])
                .field("region", [col(&raw_customers, "region")])
                .field("revenue_eur", [col(&stg_orders, "amount_eur")])
                .field("orders", [col(&stg_orders, "order_id")]),
        );
    let ltv = lake("marts/customer_ltv")
        .with(schema(&[
            ("customer_id", "BIGINT", "Customer id"),
            (
                "lifetime_value_eur",
                "DECIMAL(14,2)",
                "Revenue since the first order",
            ),
        ]))
        .with(
            ColumnLineage::default()
                .field("customer_id", [col(&stg_orders, "customer_id")])
                .field("lifetime_value_eur", [col(&stg_orders, "amount_eur")]),
        );
    let extract = |table: &str| format!("COPY (SELECT * FROM shop.public.{table}) TO STDOUT");
    vec![
        Step {
            job: job(
                "extract_orders",
                "SPARK",
                &extract("orders"),
                "Copies orders to the lake.",
                "jobs/extract.py",
            ),
            inputs: vec![orders()],
            outputs: vec![raw_orders.clone()],
            minutes: 4,
        },
        Step {
            job: job(
                "extract_customers",
                "SPARK",
                &extract("customers"),
                "Copies customers to the lake.",
                "jobs/extract.py",
            ),
            inputs: vec![customers()],
            outputs: vec![raw_customers.clone()],
            minutes: 2,
        },
        Step {
            job: job(
                "stg_orders",
                "DBT",
                "SELECT id AS order_id, customer_id, amount AS amount_eur,\n       CAST(created_at AS DATE) AS order_day\nFROM raw.orders\nWHERE NOT refunded",
                "Cleans orders: refunds removed, one row per order.",
                "models/staging/stg_orders.sql",
            ),
            inputs: vec![lake("raw/orders")],
            outputs: vec![stg_orders.clone()],
            minutes: 3,
        },
        Step {
            job: job(
                "daily_revenue",
                "DBT",
                "SELECT o.order_day AS day, c.region, SUM(o.amount_eur) AS revenue_eur,\n       COUNT(*) AS orders\nFROM staging.orders o\nJOIN raw.customers c ON c.id = o.customer_id\nGROUP BY 1, 2",
                "Revenue per day and region, for the sales dashboard.",
                "models/marts/daily_revenue.sql",
            ),
            inputs: vec![lake("staging/orders"), lake("raw/customers")],
            outputs: vec![daily],
            minutes: 6,
        },
        Step {
            job: job(
                "customer_ltv",
                "DBT",
                "SELECT customer_id, SUM(amount_eur) AS lifetime_value_eur\nFROM staging.orders\nGROUP BY 1",
                "Lifetime value per customer.",
                "models/marts/customer_ltv.sql",
            ),
            inputs: vec![lake("staging/orders")],
            outputs: vec![ltv],
            minutes: 5,
        },
        Step {
            job: Job::new("bi", "sales_dashboard_refresh")
                .with(JobType::batch("SUPERSET"))
                .with(JobDocumentation::new(
                    "Refreshes the sales dashboard's extract.",
                )),
            inputs: vec![lake("marts/daily_revenue")],
            outputs: vec![Dataset::new("superset://bi", "dashboards/sales")],
            minutes: 1,
        },
    ]
}

async fn emit(lineage: &Lineage, event: RunEvent) -> super::Result {
    lineage.ingest(event.with_producer(PRODUCER).into()).await?;
    Ok(())
}

/// Ingest a week of daily runs ending now.
pub async fn load(lineage: &Lineage) -> super::Result {
    let now = Timestamp::now();
    // Midnight UTC.
    let today = Timestamp::from_second(now.as_second() - now.as_second().rem_euclid(86_400))?;
    let steps = steps();
    for days_ago in (0..7).rev() {
        let back = Span::new().hours(24 * days_ago);
        let day = today - back;
        // The orchestrator's run, parent of every task of the day.
        let dag_run = Uuid::now_v7();
        let dag = Job::new("airflow", "shop_daily");
        // Today's runs finished minutes ago; earlier days' at the same time of day.
        let mut at = now - back - 40.minutes();
        emit(lineage, RunEvent::start(dag_run, dag.clone()).at(at)).await?;
        for (i, step) in steps.iter().enumerate() {
            let last = days_ago == 0;
            let id = Uuid::now_v7();
            let parent = Parent::new(dag_run, "airflow", "shop_daily");
            let nominal = NominalTime::new(day, Some(day + 24.hours()));
            let mut start = RunEvent::start(id, step.job.clone()).at(at);
            start.run.set_facet(parent.clone());
            start.run.set_facet(nominal.clone());
            start.inputs = step.inputs.clone();
            emit(lineage, start).await?;
            // A little variation, so durations differ from day to day.
            let took = (step.minutes + (days_ago * 7 + i as i64) % 3).minutes();
            let end = at + took;
            if last && step.job.name == "sales_dashboard_refresh" {
                // Still running: started, no end yet.
                break;
            }
            let failed = (last && step.job.name == "customer_ltv")
                || (days_ago == 3 && step.job.name == "daily_revenue");
            let kind = if failed {
                EventType::Fail
            } else {
                EventType::Complete
            };
            let mut done = RunEvent::new(kind, id, step.job.clone()).at(end);
            done.run.set_facet(parent);
            done.run.set_facet(nominal);
            done.inputs = step.inputs.clone();
            if failed {
                done.run.set_facet(ErrorMessage {
                    message: "column \"amount_eur\" is of type text but expression is of type numeric".into(),
                    programming_language: "SQL".into(),
                    stack_trace: Some(
                        "Database Error in model customer_ltv (models/marts/customer_ltv.sql)\n  column \"amount_eur\" is of type text but expression is of type numeric\n  HINT: You will need to rewrite or cast the expression.\n  compiled Code at target/run/shop/models/marts/customer_ltv.sql".into(),
                    ),
                });
            } else {
                done.outputs = step.outputs.clone();
            }
            emit(lineage, done).await?;
            at = end + 1.minute();
        }
        if days_ago > 0 {
            emit(lineage, RunEvent::complete(dag_run, dag).at(at)).await?;
        }
    }
    Ok(())
}
