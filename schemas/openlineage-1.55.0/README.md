# Vendored OpenLineage schemas

`OpenLineage.json` (spec 2-0-2) and `facets/*.json` copied unchanged from the
[OpenLineage](https://github.com/OpenLineage/OpenLineage) repository at tag `1.55.0`
(`spec/OpenLineage.json`, `spec/facets/`). Licensed Apache-2.0 by the OpenLineage project.

`tests/spec_schemas.rs` and `openlineage::testing` resolve every `$ref` to these files, so tests never reach the network.
To update: copy the files from a newer tag, bump the versions in the `facet!` declarations
under `src/model/facets/`, and run `cargo test --test spec_schemas`.
