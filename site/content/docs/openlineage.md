+++
title = "How OpenLineage works"
description = "The OpenLineage standard in brief: runs, jobs and datasets, the run lifecycle, facets, naming, and how producers, clients and backends fit together — and where this crate sits."
weight = 2
+++

[OpenLineage](https://openlineage.io) is an open standard, hosted by the LF AI & Data Foundation,
for reporting what data pipelines do. A pipeline tells a backend, as it runs, which job ran, what it
read and what it wrote. Put together, those reports answer the questions every data team asks:
*where does this table come from, what breaks if this job fails, why is this number wrong today?*

Airflow, Spark, dbt, Flink and many other tools report OpenLineage out of the box. This crate lets
Rust programs report it too, and gives you a backend to collect it.

## Runs, jobs and datasets

Everything is an **event** about three things:

| | Is | Identified by |
|---|---|---|
| **Job** | a recurring piece of work: a DAG task, a dbt model, a Spark application | `namespace` + `name` |
| **Run** | one execution of a job | a UUID (`runId`), v7 by convention |
| **Dataset** | a table, file, topic or anything else read or written | `namespace` + `name` |

A **run event** says what happened to one run, at a time, with the datasets involved:

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-12-03T10:04:12Z",
  "run": { "runId": "0193a1e4-…" },
  "job": { "namespace": "analytics", "name": "daily_sales" },
  "inputs": [{ "namespace": "postgres://db:5432", "name": "shop.public.orders" }],
  "outputs": [{ "namespace": "s3://lake", "name": "marts/daily_sales" }],
  "producer": "https://github.com/acme/etl",
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
}
```

Edges in the lineage graph come from these: an input dataset feeds the job, the job feeds its
outputs. No one draws the graph; it follows from what runs report.

## The run lifecycle

| `eventType` | Means |
|---|---|
| `START` | the run began |
| `RUNNING` | still going; carries metadata learned on the way |
| `COMPLETE` | finished successfully |
| `FAIL` | finished with an error |
| `ABORT` | stopped before finishing |
| `OTHER` | extra metadata, outside the lifecycle |

A run normally sends `START` and then exactly one of `COMPLETE`, `FAIL` or `ABORT`. Events may
arrive out of order; a backend orders them by `eventTime`.

Besides run events there are **job events** and **dataset events**, which describe a job or a
dataset without a run — for lineage that is known statically, such as a view's definition.

## Facets

Everything beyond the core is a **facet**: a named JSON object attached to a run, a job, a dataset,
or a dataset's role as input or output. The standard defines about forty — `sql`, `schema`,
`columnLineage`, `errorMessage`, `parent`, `nominalTime`, `sourceCodeLocation`,
`dataQualityAssertions` and more. Each carries `_producer` (who wrote it) and `_schemaURL` (its
schema), so anyone can add their own facet next to the standard ones without breaking readers.

Three facets do a lot of work:

- **`parent`** links a run to the run that started it — a task to its DAG run — so a backend can
  show the orchestration tree.
- **`columnLineage`** on an output dataset says which input columns each output column came from:
  lineage down to columns.
- **`lineage`** on a job or a dataset names the sources of each output explicitly, for jobs that
  write several outputs from different inputs.

## Naming

Lineage only joins up when every producer names the same table the same way. The standard's
[naming conventions](https://openlineage.io/docs/spec/naming) fix the namespace and name per
system: a Postgres table is `postgres://host:5432` + `db.schema.table`, an S3 object is
`s3://bucket` + its key. This crate's `Dataset::postgres`, `Dataset::s3` and friends follow them,
so a table your Rust job writes is the same node as the table Spark reads.

## Producers, clients, backends

- A **producer** is the tool that emits events — your Rust program, an Airflow integration.
- A **client** library builds and sends them, configured by `openlineage.yml` or `OPENLINEAGE_*`
  variables; the Python, Java and this crate's client read the same configuration.
- A **transport** carries them: HTTP to a backend, Kafka, a file, the console.
- A **backend** collects them and answers questions. [Marquez](https://marquezproject.ai) is the
  reference backend; `rustlineage serve` is a small one that speaks the same ingest API and
  ships a console. Data catalogs (DataHub, OpenMetadata, Atlan and others) ingest it too.

This crate covers all three parts for Rust: the [model](https://docs.rs/rustlineage), the
[client](@/docs/getting-started.md), and the [server](@/docs/server.md) with its
[console](@/docs/console.md).
