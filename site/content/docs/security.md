+++
title = "Security"
description = "What the client and the server protect, and what stays your job."
weight = 9
+++

## Secrets

API keys, client secrets, tokens, custom header values and Kafka properties are held as secrets:
they never appear in `Debug` output, error messages or log lines. Backend responses kept in errors
have the configured secrets masked. URLs are logged without user info, query or fragment.

Every credential parameter takes a `SecretString` (re-exported from `secrecy`) as well as a
string, so a secret from your own vault never has to become a plain `String`.

Keep secrets out of `openlineage.yml`: a variable such as `OPENLINEAGE__TRANSPORT__AUTH__APIKEY`
completes the file.

## Transport security

- TLS certificates are always verified; `verify: false` is refused. Trust a private CA with
  `sslContext.caCertPath`, present a client certificate with `clientCertPath` + `clientKeyPath`.
- Credentials sent over plain `http://` to anything but loopback log a warning. To refuse
  instead, check `client.destination().plaintext()` at startup; it covers composite children and
  Kafka without TLS.
- Kafka properties are checked when the transport is built; an error names the property, never its
  value.
- Redirects are not followed: a redirected POST would silently lose the event and could carry
  credentials elsewhere. The 3xx is reported as an error.

## Bounded resources

- Every emit ends within the retry policy's `max_elapsed`; every request has a timeout.
- `Retry-After` is honoured up to `max_delay`.
- At most 4 KiB of an error body and 64 KiB of a token response are read.
- The `spawn_emit` queue is bounded; overflow is dropped and counted.
- Configuration files over 1 MiB and YAML exceeding the parser's alias and depth budgets are
  refused. Validation is bounded in depth and output on hostile events.

## The server

- `rustlineage serve` listens on loopback unless told otherwise, and warns when it listens beyond
  loopback without a token. With `--token`, every route needs
  `Authorization: Bearer <token>` except `/healthz`, `/` and the console's own files (the console
  asks for the token and sends it with each API call); the comparison takes the same time wherever the tokens differ,
  and the token is never logged.
- The embeddable router has no authentication of its own: mount it behind yours.
- Every request is bounded: 4 MiB bodies before and after decompression (a gzip bomb stops at the
  limit), 128 levels of JSON nesting, 1,000 facets and 10,000 lineage sources per event, 1,000 events per batch, page and graph
  caps. The index forgets the oldest runs and events past its caps; the memory store keeps the
  newest 100,000 events. A slow live subscriber never delays ingest. See [limits](@/docs/server.md#limits).
- Events are validated before they are stored; the store is written before anything is indexed or
  acknowledged, by one writer, and a file store refuses a second process.
- An event that was acknowledged is stored whole: a write that fails is taken back, and a sender
  that disconnects half-way does not leave the store and the index apart.
- `tail`, `graph` and `check` escape control characters in everything that comes from an event.
- The ingest path is fuzzed.

## Supply chain

`cargo deny` (advisories, bans, licences, sources) gates every change. The crate forbids `unsafe`.
The model alone (`default-features = false`) depends on serde, serde_json, jiff, uuid and thiserror;
the server alone (`--features server`) does not pull in the client's HTTP or TLS stack.

## Reporting

Report vulnerabilities privately, as [SECURITY.md](https://github.com/hupe1980/rustlineage/blob/main/SECURITY.md)
describes. It also shows how to verify a release: binaries come with a CycloneDX bill of materials
and build provenance.
