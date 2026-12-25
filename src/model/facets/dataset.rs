//! Dataset, input-dataset and output-dataset facets.

use super::{Extra, LineageFieldEntry, LineageInput, Owner};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// `schema`: the dataset's fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    /// The fields, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<SchemaField>,
}
facet!(
    Schema,
    "schema",
    "1-2-0",
    "SchemaDatasetFacet",
    "SchemaDatasetFacet",
    [DatasetFacet]
);

impl Schema {
    /// Fields from `(name, type)` pairs.
    pub fn from_fields<I, N, T>(fields: I) -> Self
    where
        I: IntoIterator<Item = (N, T)>,
        N: Into<String>,
        T: Into<String>,
    {
        Self {
            fields: fields
                .into_iter()
                .map(|(name, kind)| SchemaField::new(name, kind))
                .collect(),
        }
    }
}

/// One schema field; nested for structs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaField {
    /// Field name.
    pub name: String,
    /// Type name in the source system.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// 1-based position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal_position: Option<u64>,
    /// Sub-fields of a struct, map or list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<SchemaField>,
}

impl SchemaField {
    /// A field `name` of type `kind`.
    pub fn new(name: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: Some(kind.into()),
            ..Self::default()
        }
    }
}

/// `dataSource`: the system the dataset lives in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataSource {
    /// Source name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Source URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}
facet!(
    DataSource,
    "dataSource",
    "1-0-1",
    "DatasourceDatasetFacet",
    "DatasourceDatasetFacet",
    [DatasetFacet]
);

/// `documentation` on a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetDocumentation {
    /// The documentation.
    pub description: String,
    /// MIME type of `description`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}
facet!(
    DatasetDocumentation,
    "documentation",
    "1-1-0",
    "DocumentationDatasetFacet",
    "DocumentationDatasetFacet",
    [DatasetFacet]
);

/// `ownership` of a dataset.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetOwnership {
    /// The owners.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<Owner>,
}
facet!(
    DatasetOwnership,
    "ownership",
    "1-0-1",
    "OwnershipDatasetFacet",
    "OwnershipDatasetFacet",
    [DatasetFacet]
);

/// `version`: the dataset version read or written (e.g. an Iceberg snapshot id).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetVersion {
    /// The version.
    pub dataset_version: String,
    /// Other members.
    #[serde(flatten)]
    pub extra: Extra,
}
facet!(
    DatasetVersion,
    "version",
    "1-0-1",
    "DatasetVersionDatasetFacet",
    "DatasetVersionDatasetFacet",
    [DatasetFacet]
);

impl DatasetVersion {
    /// Version `version`.
    pub fn new(version: impl ToString) -> Self {
        Self {
            dataset_version: version.to_string(),
            extra: Extra::new(),
        }
    }
}

/// `storage`: the storage layer and file format.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Storage {
    /// Storage layer, e.g. `"iceberg"`, `"delta"`.
    pub storage_layer: String,
    /// File format, e.g. `"parquet"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_format: Option<String>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Extra,
}
facet!(
    Storage,
    "storage",
    "1-0-1",
    "StorageDatasetFacet",
    "StorageDatasetFacet",
    [DatasetFacet]
);

/// `symlinks`: other names of the same dataset (e.g. a table name for a path).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Symlinks {
    /// The other identifiers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub identifiers: Vec<SymlinkIdentifier>,
}
facet!(
    Symlinks,
    "symlinks",
    "1-0-1",
    "SymlinksDatasetFacet",
    "SymlinksDatasetFacet",
    [DatasetFacet]
);

/// One alternative identifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymlinkIdentifier {
    /// Namespace.
    pub namespace: String,
    /// Name.
    pub name: String,
    /// Identifier type, e.g. `"TABLE"`.
    #[serde(rename = "type")]
    pub kind: String,
}

/// `lifecycleStateChange`: the job created, dropped, renamed… the dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleStateChange {
    /// The change.
    pub lifecycle_state_change: LifecycleState,
    /// The old identity, for renames.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_identifier: Option<PreviousIdentifier>,
}
facet!(
    LifecycleStateChange,
    "lifecycleStateChange",
    "1-0-1",
    "LifecycleStateChangeDatasetFacet",
    "LifecycleStateChangeDatasetFacet",
    [DatasetFacet]
);

/// A dataset lifecycle change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum LifecycleState {
    /// Schema altered.
    Alter,
    /// Created.
    Create,
    /// Dropped.
    Drop,
    /// Overwritten.
    Overwrite,
    /// Renamed.
    Rename,
    /// Truncated.
    Truncate,
}

/// A dataset's previous identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviousIdentifier {
    /// Old name.
    pub name: String,
    /// Old namespace.
    pub namespace: String,
}

/// `columnLineage`: which input fields each output field is computed from.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ColumnLineage {
    /// Output field → its inputs.
    pub fields: BTreeMap<String, ColumnLineageField>,
    /// Inputs that affect the whole dataset (filters, joins, grouping).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dataset: Vec<InputField>,
}
facet!(
    ColumnLineage,
    "columnLineage",
    "1-2-0",
    "ColumnLineageDatasetFacet",
    "ColumnLineageDatasetFacet",
    [DatasetFacet]
);

impl ColumnLineage {
    /// Add `output` as computed from `inputs`.
    pub fn field(
        mut self,
        output: impl Into<String>,
        inputs: impl IntoIterator<Item = InputField>,
    ) -> Self {
        self.fields.insert(
            output.into(),
            ColumnLineageField {
                input_fields: inputs.into_iter().collect(),
                extra: Extra::new(),
            },
        );
        self
    }
}

/// The inputs of one output field.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnLineageField {
    /// The input fields.
    pub input_fields: Vec<InputField>,
    /// Other members (including the deprecated `transformationDescription`/`transformationType`).
    #[serde(flatten)]
    pub extra: Extra,
}

/// A field of an input dataset.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InputField {
    /// Input dataset namespace.
    pub namespace: String,
    /// Input dataset name.
    pub name: String,
    /// The field.
    pub field: String,
    /// How it is transformed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transformations: Vec<Transformation>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Extra,
}

impl InputField {
    /// Field `field` of dataset `namespace`/`name`, copied unchanged (`DIRECT`/`IDENTITY`).
    pub fn new(
        namespace: impl Into<String>,
        name: impl Into<String>,
        field: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            field: field.into(),
            transformations: Vec::new(),
            extra: Extra::new(),
        }
    }

    /// Add a transformation.
    pub fn transformed(mut self, transformation: Transformation) -> Self {
        self.transformations.push(transformation);
        self
    }
}

/// A column-lineage transformation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Transformation {
    /// `"DIRECT"` or `"INDIRECT"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Subtype, e.g. `"IDENTITY"`, `"AGGREGATION"`, `"FILTER"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtype: Option<String>,
    /// Description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Whether it masks data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub masking: Option<bool>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Extra,
}

impl Transformation {
    /// `DIRECT` with `subtype`.
    pub fn direct(subtype: impl Into<String>) -> Self {
        Self {
            kind: "DIRECT".into(),
            subtype: Some(subtype.into()),
            ..Self::default()
        }
    }

    /// `INDIRECT` with `subtype`.
    pub fn indirect(subtype: impl Into<String>) -> Self {
        Self {
            kind: "INDIRECT".into(),
            subtype: Some(subtype.into()),
            ..Self::default()
        }
    }
}

/// `catalog`: the catalog the dataset is registered in.
///
/// Also the input to [`Dataset::iceberg`](crate::Dataset::iceberg).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Catalog {
    /// Table format, e.g. `"iceberg"`.
    pub framework: String,
    /// Catalog type, e.g. `"rest"`, `"glue"`, `"hive"`, `"jdbc"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Catalog name as configured.
    pub name: String,
    /// Catalog URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_uri: Option<String>,
    /// Warehouse location.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warehouse_uri: Option<String>,
    /// System the catalog is configured in, e.g. `"spark"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Catalog properties.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub catalog_properties: BTreeMap<String, String>,
}
facet!(
    Catalog,
    "catalog",
    "1-1-0",
    "CatalogDatasetFacet",
    "CatalogDatasetFacet",
    [DatasetFacet]
);

impl Catalog {
    /// An Iceberg REST catalog `name` at `uri`.
    pub fn iceberg_rest(uri: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            framework: "iceberg".into(),
            kind: "rest".into(),
            name: name.into(),
            metadata_uri: Some(uri.into()),
            ..Self::default()
        }
    }

    /// An Iceberg catalog in AWS Glue for `account` in `region`.
    pub fn iceberg_glue(region: impl AsRef<str>, account: impl AsRef<str>) -> Self {
        Self {
            framework: "iceberg".into(),
            kind: "glue".into(),
            name: "glue".into(),
            metadata_uri: Some(format!(
                "arn:aws:glue:{}:{}",
                region.as_ref(),
                account.as_ref()
            )),
            ..Self::default()
        }
    }

    /// An Iceberg catalog in a Hive metastore `name` at `uri` (`thrift://host:port`).
    pub fn iceberg_hive(uri: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            framework: "iceberg".into(),
            kind: "hive".into(),
            name: name.into(),
            metadata_uri: Some(uri.into()),
            ..Self::default()
        }
    }

    /// Set the warehouse location.
    pub fn warehouse(mut self, uri: impl Into<String>) -> Self {
        self.warehouse_uri = Some(uri.into());
        self
    }
}

/// `datasetType`: what kind of dataset this is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetType {
    /// E.g. `"TABLE"`, `"VIEW"`, `"TOPIC"`, `"FILE"`.
    pub dataset_type: String,
    /// Finer kind, e.g. `"MATERIALIZED"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_type: Option<String>,
}
facet!(
    DatasetType,
    "datasetType",
    "1-0-1",
    "DatasetTypeDatasetFacet",
    "DatasetTypeDatasetFacet",
    [DatasetFacet]
);

impl DatasetType {
    /// A dataset of `kind`.
    pub fn new(kind: impl Into<String>) -> Self {
        Self {
            dataset_type: kind.into(),
            sub_type: None,
        }
    }
}

/// `hierarchy`: the containers of the dataset, outermost first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hierarchy {
    /// Levels, e.g. database → schema → table.
    pub hierarchy: Vec<HierarchyLevel>,
}
facet!(
    Hierarchy,
    "hierarchy",
    "1-0-0",
    "HierarchyDatasetFacet",
    "HierarchyDatasetFacet",
    [DatasetFacet]
);

/// One level of a hierarchy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HierarchyLevel {
    /// Level type, e.g. `"DATABASE"`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Level name.
    pub name: String,
}

/// `tags` on a dataset (optionally on one field).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetTags {
    /// The tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<DatasetTag>,
}
facet!(
    DatasetTags,
    "tags",
    "1-0-0",
    "TagsDatasetFacet",
    "TagsDatasetFacet",
    [DatasetFacet]
);

/// A dataset tag.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetTag {
    /// Key.
    pub key: String,
    /// Value.
    pub value: String,
    /// Where the tag came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// The field the tag applies to; the whole dataset when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

/// `dataQualityMetrics` on a dataset.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataQualityMetrics {
    /// Rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_count: Option<u64>,
    /// When the data last changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_updated: Option<Timestamp>,
    /// When the metrics were captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_date: Option<Timestamp>,
    /// Column name → metrics.
    pub column_metrics: BTreeMap<String, ColumnMetrics>,
}
facet!(
    DataQualityMetrics,
    "dataQualityMetrics",
    "1-0-1",
    "DataQualityMetricsDatasetFacet",
    "DataQualityMetricsDatasetFacet",
    [DatasetFacet]
);

/// `dataQualityMetrics` on an input dataset.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputDataQualityMetrics {
    /// Rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_count: Option<u64>,
    /// When the data last changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_updated: Option<Timestamp>,
    /// Column name → metrics.
    pub column_metrics: BTreeMap<String, ColumnMetrics>,
}
facet!(
    InputDataQualityMetrics,
    "dataQualityMetrics",
    "1-0-3",
    "DataQualityMetricsInputDatasetFacet",
    "DataQualityMetricsInputDatasetFacet",
    [InputDatasetFacet]
);

/// Metrics of one column.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnMetrics {
    /// Nulls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_count: Option<u64>,
    /// Distinct values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct_count: Option<u64>,
    /// Sum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sum: Option<f64>,
    /// Count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<f64>,
    /// Minimum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Maximum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    /// Quantile (as a string key such as `"0.5"`) → value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub quantiles: BTreeMap<String, f64>,
}

/// `lineage` on a dataset: which sources feed it, at dataset and field level.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatasetLineage {
    /// Dataset-level sources.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<LineageInput>,
    /// Field → its sources.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, LineageFieldEntry>,
}
facet!(
    DatasetLineage,
    "lineage",
    "1-0-0",
    "LineageFacet",
    "LineageDatasetFacet",
    [DatasetFacet]
);

/// `dataQualityAssertions` on an input dataset: checks run against it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DataQualityAssertions {
    /// The assertions.
    pub assertions: Vec<Assertion>,
}
facet!(
    DataQualityAssertions,
    "dataQualityAssertions",
    "1-2-0",
    "DataQualityAssertionsDatasetFacet",
    "DataQualityAssertionsDatasetFacet",
    [InputDatasetFacet]
);

/// One data-quality check result.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Assertion {
    /// Kind of check, e.g. `"not_null"`, `"row_count"`.
    pub assertion: String,
    /// `true` when no issues were found.
    pub success: bool,
    /// `"pass"`, `"fail"`, `"error"` (could not be evaluated) or `"skip"` (not executed); takes
    /// precedence over `success`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// Column checked; the whole dataset when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// `"error"` or `"warn"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    /// Check name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// What it checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Expected value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<String>,
    /// Observed value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
    /// Check body, e.g. SQL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Content type of `content`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Check-specific inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Extra>,
}

impl Assertion {
    /// A check `assertion` that passed or failed.
    pub fn new(assertion: impl Into<String>, success: bool) -> Self {
        Self {
            assertion: assertion.into(),
            success,
            ..Self::default()
        }
    }
}

/// `inputStatistics`: what the job read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputStatistics {
    /// Rows read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Bytes read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Files read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_count: Option<u64>,
}
facet!(
    InputStatistics,
    "inputStatistics",
    "1-0-0",
    "InputStatisticsInputDatasetFacet",
    "InputStatisticsInputDatasetFacet",
    [InputDatasetFacet]
);

/// `outputStatistics`: what the job wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputStatistics {
    /// Rows written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    /// Bytes written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Files written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_count: Option<u64>,
}
facet!(
    OutputStatistics,
    "outputStatistics",
    "1-0-2",
    "OutputStatisticsOutputDatasetFacet",
    "OutputStatisticsOutputDatasetFacet",
    [OutputDatasetFacet]
);

/// `subset` on an input dataset: only part of it was read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputSubset {
    /// Which part.
    pub input_condition: SubsetCondition,
}
facet!(
    InputSubset,
    "subset",
    "1-0-0",
    "BaseSubsetDatasetFacet",
    "InputSubsetInputDatasetFacet",
    [InputDatasetFacet]
);

/// `subset` on an output dataset: only part of it was written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputSubset {
    /// Which part.
    pub output_condition: SubsetCondition,
}
facet!(
    OutputSubset,
    "subset",
    "1-0-0",
    "BaseSubsetDatasetFacet",
    "OutputSubsetOutputDatasetFacet",
    [OutputDatasetFacet]
);

/// A condition selecting part of a dataset.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SubsetCondition {
    /// Files or prefixes.
    Location {
        /// The locations.
        locations: Vec<String>,
    },
    /// Partitions.
    Partition {
        /// The partitions.
        partitions: Vec<SubsetPartition>,
    },
    /// Two conditions joined by `AND` or `OR`.
    Binary {
        /// Left side.
        left: Box<SubsetCondition>,
        /// Right side.
        right: Box<SubsetCondition>,
        /// `"AND"` or `"OR"`.
        operator: String,
    },
    /// A comparison of a field with a literal or another field.
    Compare {
        /// Left side.
        left: CompareExpression,
        /// Right side.
        right: CompareExpression,
        /// `"EQUAL"`, `"GREATER_THAN"`, `"GREATER_EQUAL_THAN"`, `"LESS_THAN"`, `"LESS_EQUAL_THAN"`.
        comparison: String,
    },
}

/// One partition of a subset.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SubsetPartition {
    /// Partition identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identifier: Option<String>,
    /// Dimension → value.
    pub dimensions: Extra,
}

/// One side of a subset comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum CompareExpression {
    /// A field.
    Field {
        /// Field name.
        field: String,
    },
    /// A literal.
    Literal {
        /// The value.
        value: String,
    },
}
