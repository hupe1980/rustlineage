//! `Dataset` constructors follow the OpenLineage dataset naming conventions.

use rustlineage::Dataset;
use rustlineage::facets::Catalog;

fn id(dataset: &Dataset) -> (&str, &str) {
    (&dataset.namespace, &dataset.name)
}

#[test]
fn constructors_match_the_conventions_table() {
    let cases = [
        (
            Dataset::postgres("db:5432", "app.public.orders"),
            ("postgres://db:5432", "app.public.orders"),
        ),
        (
            Dataset::mysql("db:3306", "app.orders"),
            ("mysql://db:3306", "app.orders"),
        ),
        (
            Dataset::mssql("db:1433", "app.dbo.orders"),
            ("mssql://db:1433", "app.dbo.orders"),
        ),
        (
            Dataset::trino("trino:8080", "hive.sales.orders"),
            ("trino://trino:8080", "hive.sales.orders"),
        ),
        (
            Dataset::redshift("prod.eu-west-1:5439", "dev.public.orders"),
            ("redshift://prod.eu-west-1:5439", "dev.public.orders"),
        ),
        (
            Dataset::kafka("b1:9092,b2:9092", "orders"),
            ("kafka://b1:9092", "orders"),
        ),
        (
            Dataset::bigquery("proj.sales.orders"),
            ("bigquery", "proj.sales.orders"),
        ),
        (
            Dataset::s3("lake", "raw/orders.parquet"),
            ("s3://lake", "raw/orders.parquet"),
        ),
        (
            Dataset::gcs("lake", "raw/orders.parquet"),
            ("gs://lake", "raw/orders.parquet"),
        ),
        (
            Dataset::adls("acct", "data", "raw/orders"),
            ("abfss://data@acct.dfs.core.windows.net", "raw/orders"),
        ),
        (
            Dataset::azure_blob("acct", "data", "raw/orders.csv"),
            ("wasbs://data@acct.dfs.core.windows.net", "raw/orders.csv"),
        ),
        (
            Dataset::hdfs("nn:8020", "/warehouse/orders"),
            ("hdfs://nn:8020", "/warehouse/orders"),
        ),
        (
            Dataset::file("/tmp/orders.csv"),
            ("file", "/tmp/orders.csv"),
        ),
    ];
    for (dataset, expected) in &cases {
        assert_eq!(id(dataset), *expected);
    }
}

#[test]
fn snowflake_accepts_both_account_forms() {
    let preferred = Dataset::snowflake("myorg-myaccount", "db.sch.t");
    assert_eq!(id(&preferred), ("snowflake://myorg-myaccount", "db.sch.t"));
    let locator = Dataset::snowflake("xy12345.eu-central-1.aws", "db.sch.t");
    assert_eq!(
        id(&locator),
        ("snowflake://xy12345.eu-central-1.aws", "db.sch.t")
    );
}

#[test]
fn iceberg_uses_the_catalog_row_and_attaches_the_catalog_facet() {
    let glue = Dataset::iceberg(
        Catalog::iceberg_glue("eu-west-1", "123456789012"),
        "sales.orders",
    );
    assert_eq!(
        id(&glue),
        ("arn:aws:glue:eu-west-1:123456789012", "table/sales/orders")
    );

    let hive = Dataset::iceberg(
        Catalog::iceberg_hive("thrift://metastore:9083", "hms"),
        "sales.orders",
    );
    assert_eq!(id(&hive), ("hive://metastore:9083", "sales.orders"));

    let rest_catalog =
        Catalog::iceberg_rest("https://catalog.example.test", "prod").warehouse("s3://lake");
    let rest = Dataset::iceberg(rest_catalog.clone(), "sales.orders");
    assert_eq!(id(&rest), ("https://catalog.example.test", "sales.orders"));
    assert_eq!(rest.facet::<Catalog>().unwrap(), Some(rest_catalog));
}
