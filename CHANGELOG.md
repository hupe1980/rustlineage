# Changelog

## 0.3.0 — 2026-12-25

### Breaking

- `KafkaTransport::new` is now `KafkaTransport::builder(servers, topic)…build()?`. Properties are
  checked at build: an unknown, unsupported or malformed one is refused by name instead of ignored,
  and SASL needs an explicit `sasl.mechanism`.
- `Store::append` takes a slice of events, kept all or none; `Store::replay` hands events to a
  callback as they are read.
- The server's graph shows current lineage: a completed run replaces the edges and column lineage
  its job reported before.
- A retried event is a duplicate only if its content is the same, not just its run, type and time.
- `Assertion` has a `status`; `Limits` has a `max_batch`.

### Added

- OpenLineage 1.56.0, with the `parent` job facet (`facets::JobParent`).
- `rustlineage graph`: upstream and downstream of a job or dataset, from a server or a file, as a
  tree, Mermaid or JSON.
- `POST /api/v1/lineage/batch` and `Lineage::ingest_batch`: many events in one write, with a report
  of the refused ones.
- The server reads `lineage` facets for edges and column lineage.
- Kafka takes every connection and producer property by its Java or librdkafka name, OAuth
  (`OAUTHBEARER`) included.
- Releases carry a CycloneDX bill of materials and build provenance; see `SECURITY.md`.

### Fixed

- An event stored while its sender disconnected was missing from the index until a restart.
- A write cut short by a full disk corrupted the event after it.
- A last line without a line break was removed when the file was opened.
- A stream follower stayed silent after a server with a memory store restarted.
- Late events no longer replace newer facets, and a job's latest run is the one that began last.
- A refused Kafka login is an error at once instead of being retried.
- `serde_json` is at least 1.0.157 (RUSTSEC-2026-0649, -0650, -0659).

## 0.2.0 — 2026-12-03

### Breaking

- The console transport writes to standard error, like the Python and Java clients; a program's
  standard output stays its own. For stdout, use `file` with `log_file_path: /dev/stdout`.
- Credential parameters (`api_key`, `jwt`, `oauth2`'s secret, `header` values, Kafka properties)
  take `impl Into<SecretString>`; strings still work.

### Added

- `Client::prepare`: the event exactly as it will be sent, or why it will not be
  (`Prepared`, `Skip`).
- `Client::destination` and `Client::source`: where events go and where the configuration came
  from, as values; `Destination::plaintext` for startup checks. Custom transports report their
  type name, or override `Transport::destination`.
- `Client::from_file`: configuration from a path the application names, with the usual overlays.
- `SecretString` is re-exported.

### Fixed

- `JsonlStore::open` (and `serve --store`) creates missing parent directories.

## 0.1.2 — 2026-12-03

- `openlineage.yml`: a YAML alias bomb is refused after 10,000 replayed events, at once.
- Package metadata points at the renamed repository and the documentation site.
- Release archives for Linux and macOS, and `brew install hupe1980/tap/rustlineage`.

## 0.1.0 — 2026-12-03

First release.

### Model

- Typed OpenLineage 2-0-2 events and all 40 core facets of OpenLineage 1.55.0, checked against
  the official JSON schemas; unknown members and custom facets survive a read and a write.
- `Dataset` constructors that follow the naming conventions (Postgres, Snowflake, BigQuery, Kafka,
  S3, GCS, ADLS, Iceberg catalogs and more).
- `Event::validate` reports every problem with its JSON path.

### Client

- `Client::from_env()` reads `openlineage.yml` and `OPENLINEAGE_*` like the Python and Java
  clients.
- `scope` and the run guard: START, then COMPLETE or FAIL with the error; parent runs.
- Transports: `http` (API key, JWT, OAuth2, custom CA, mTLS, gzip), `kafka`, `file`, `console`,
  `composite`.
- Bounded delivery: retries with backoff and `Retry-After`, a deadline per emit, a bounded queue
  for `spawn_emit`.
- `testing`: a recording client that checks events against the bundled official schemas.

### Server and console

- `server`: an embeddable lineage server with Marquez-compatible ingest, queries, lineage graphs
  down to columns, search, live events and an OpenAPI document; memory and JSON-lines stores.
- `ui`: a web console with an overview, lineage graphs, job, dataset and run pages, and live
  updates.

### Command line

- `rustlineage serve` (with `--demo`, `--store`, `--token`), `tail` and `check`.
