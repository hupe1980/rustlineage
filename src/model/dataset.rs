use crate::model::Extra;
use crate::model::facets::{
    Catalog, DatasetFacet, FacetError, Facets, InputDatasetFacet, OutputDatasetFacet,
};
use serde::{Deserialize, Serialize};

/// A dataset — a table, topic, file or path — identified by namespace and name.
///
/// The constructors follow the [OpenLineage naming conventions](https://openlineage.io/docs/spec/naming),
/// so the same table gets the same identity from every producer:
///
/// ```
/// use rustlineage::Dataset;
/// use rustlineage::facets::Catalog;
///
/// let orders = Dataset::postgres("db:5432", "shop.public.orders");
/// assert_eq!((orders.namespace.as_str(), orders.name.as_str()), ("postgres://db:5432", "shop.public.orders"));
///
/// let daily = Dataset::iceberg(Catalog::iceberg_rest("https://catalog.example/api", "prod"), "sales.daily");
/// assert_eq!(daily.namespace, "https://catalog.example/api");
/// ```
///
/// Constructors never fail: an empty name is reported by
/// [`Event::validate`](crate::Event::validate) with the field's path.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Dataset {
    /// The namespace: the system and location that holds the dataset.
    pub namespace: String,
    /// The name, unique within the namespace.
    pub name: String,
    /// Dataset facets.
    #[serde(default, skip_serializing_if = "Facets::is_empty")]
    pub facets: Facets,
    /// Facets that only apply when the dataset is an input (`inputFacets`).
    #[serde(
        rename = "inputFacets",
        default,
        skip_serializing_if = "Facets::is_empty"
    )]
    pub input_facets: Facets,
    /// Facets that only apply when the dataset is an output (`outputFacets`).
    #[serde(
        rename = "outputFacets",
        default,
        skip_serializing_if = "Facets::is_empty"
    )]
    pub output_facets: Facets,
    /// Members this crate does not know, kept verbatim.
    #[serde(flatten)]
    pub extra: Extra,
}

impl Dataset {
    /// Dataset `name` in `namespace`.
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            facets: Facets::new(),
            input_facets: Facets::new(),
            output_facets: Facets::new(),
            extra: Extra::new(),
        }
    }

    /// PostgreSQL table: `postgres://{host}:{port}`, `{database}.{schema}.{table}`.
    pub fn postgres(host_port: impl AsRef<str>, database_schema_table: impl Into<String>) -> Self {
        Self::new(
            format!("postgres://{}", host_port.as_ref()),
            database_schema_table,
        )
    }

    /// MySQL table: `mysql://{host}:{port}`, `{database}.{table}`.
    pub fn mysql(host_port: impl AsRef<str>, database_table: impl Into<String>) -> Self {
        Self::new(format!("mysql://{}", host_port.as_ref()), database_table)
    }

    /// SQL Server table: `mssql://{host}:{port}`, `{database}.{schema}.{table}`.
    pub fn mssql(host_port: impl AsRef<str>, database_schema_table: impl Into<String>) -> Self {
        Self::new(
            format!("mssql://{}", host_port.as_ref()),
            database_schema_table,
        )
    }

    /// Trino table: `trino://{host}:{port}`, `{catalog}.{schema}.{table}`.
    pub fn trino(host_port: impl AsRef<str>, catalog_schema_table: impl Into<String>) -> Self {
        Self::new(
            format!("trino://{}", host_port.as_ref()),
            catalog_schema_table,
        )
    }

    /// Kafka topic: `kafka://{host}:{port}`, `{topic}` (first bootstrap server).
    pub fn kafka(bootstrap_server: impl AsRef<str>, topic: impl Into<String>) -> Self {
        let first = bootstrap_server
            .as_ref()
            .split(',')
            .next()
            .unwrap_or_default();
        Self::new(format!("kafka://{}", first.trim()), topic)
    }

    /// Redshift table: `redshift://{cluster}.{region}:{port}`, `{database}.{schema}.{table}`.
    pub fn redshift(
        cluster_region_port: impl AsRef<str>,
        database_schema_table: impl Into<String>,
    ) -> Self {
        Self::new(
            format!("redshift://{}", cluster_region_port.as_ref()),
            database_schema_table,
        )
    }

    /// BigQuery table: `bigquery`, `{project}.{dataset}.{table}`.
    pub fn bigquery(project_dataset_table: impl Into<String>) -> Self {
        Self::new("bigquery", project_dataset_table)
    }

    /// Snowflake table: `snowflake://{organization}-{account}` (preferred) or the account
    /// locator form, `{database}.{schema}.{table}`.
    pub fn snowflake(account: impl AsRef<str>, database_schema_table: impl Into<String>) -> Self {
        Self::new(
            format!("snowflake://{}", account.as_ref()),
            database_schema_table,
        )
    }

    /// S3 object or prefix: `s3://{bucket}`, `{key}`.
    pub fn s3(bucket: impl AsRef<str>, key: impl Into<String>) -> Self {
        Self::new(format!("s3://{}", bucket.as_ref()), key)
    }

    /// Google Cloud Storage object or prefix: `gs://{bucket}`, `{key}`.
    pub fn gcs(bucket: impl AsRef<str>, key: impl Into<String>) -> Self {
        Self::new(format!("gs://{}", bucket.as_ref()), key)
    }

    /// Azure Data Lake Gen2 path: `abfss://{container}@{account}.dfs.core.windows.net`, `{path}`.
    pub fn adls(
        account: impl AsRef<str>,
        container: impl AsRef<str>,
        path: impl Into<String>,
    ) -> Self {
        Self::new(
            format!(
                "abfss://{}@{}.dfs.core.windows.net",
                container.as_ref(),
                account.as_ref()
            ),
            path,
        )
    }

    /// Azure Blob Storage object: `wasbs://{container}@{account}.dfs.core.windows.net`, `{key}`
    /// (the host as the naming conventions give it).
    pub fn azure_blob(
        account: impl AsRef<str>,
        container: impl AsRef<str>,
        key: impl Into<String>,
    ) -> Self {
        Self::new(
            format!(
                "wasbs://{}@{}.dfs.core.windows.net",
                container.as_ref(),
                account.as_ref()
            ),
            key,
        )
    }

    /// HDFS path: `hdfs://{namenode}:{port}`, `{path}`.
    pub fn hdfs(namenode_port: impl AsRef<str>, path: impl Into<String>) -> Self {
        Self::new(format!("hdfs://{}", namenode_port.as_ref()), path)
    }

    /// Local file: `file`, `{path}`.
    pub fn file(path: impl Into<String>) -> Self {
        Self::new("file", path)
    }

    /// Iceberg table `namespace.table` in `catalog`, with the catalog facet attached.
    ///
    /// The naming conventions have no Iceberg row; the catalog's own row is used where one
    /// exists (Glue: `arn:aws:glue:{region}:{account}`, `table/{database}/{table}`; Hive:
    /// `hive://{host}:{port}`, `{database}.{table}`). Otherwise — a REST catalog — the
    /// namespace is the catalog URI and the name the table identifier.
    pub fn iceberg(catalog: Catalog, table: impl Into<String>) -> Self {
        let table = table.into();
        let uri = catalog.metadata_uri.clone().unwrap_or_default();
        let (namespace, name) = match catalog.kind.as_str() {
            "glue" => {
                let (database, table) = table.rsplit_once('.').unwrap_or(("", &table));
                (uri, format!("table/{database}/{table}"))
            }
            "hive" => (
                uri.strip_prefix("thrift://")
                    .map(|host| format!("hive://{host}"))
                    .unwrap_or(uri),
                table,
            ),
            _ => (uri, table),
        };
        Self::new(namespace, name).with(catalog)
    }

    /// The typed facet `F`, if present.
    pub fn facet<F: DatasetFacet>(&self) -> Result<Option<F>, FacetError> {
        self.facets.get()
    }

    /// Set facet `F`.
    pub fn set_facet<F: DatasetFacet>(&mut self, facet: F) {
        self.facets.set(facet);
    }

    /// With facet `F`.
    pub fn with<F: DatasetFacet>(mut self, facet: F) -> Self {
        self.facets.set(facet);
        self
    }

    /// The typed input facet `F`, if present.
    pub fn input_facet<F: InputDatasetFacet>(&self) -> Result<Option<F>, FacetError> {
        self.input_facets.get()
    }

    /// Set input facet `F`.
    pub fn set_input_facet<F: InputDatasetFacet>(&mut self, facet: F) {
        self.input_facets.set(facet);
    }

    /// With input facet `F`.
    pub fn with_input<F: InputDatasetFacet>(mut self, facet: F) -> Self {
        self.input_facets.set(facet);
        self
    }

    /// The typed output facet `F`, if present.
    pub fn output_facet<F: OutputDatasetFacet>(&self) -> Result<Option<F>, FacetError> {
        self.output_facets.get()
    }

    /// Set output facet `F`.
    pub fn set_output_facet<F: OutputDatasetFacet>(&mut self, facet: F) {
        self.output_facets.set(facet);
    }

    /// With output facet `F`.
    pub fn with_output<F: OutputDatasetFacet>(mut self, facet: F) -> Self {
        self.output_facets.set(facet);
        self
    }

    pub(crate) fn fill_producer(&mut self, producer: &str) {
        self.facets.fill_producer(producer);
        self.input_facets.fill_producer(producer);
        self.output_facets.fill_producer(producer);
    }
}
