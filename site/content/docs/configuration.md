+++
title = "Configuration"
description = "Point the client somewhere: openlineage.yml and every OPENLINEAGE_* variable, the way the Python and Java clients read them."
weight = 4
+++

`Client::from_env()` reads configuration the way the Python and Java clients do (contract of the
Python client 1.56.0), so a mixed estate shares one `openlineage.yml`.

## A complete file

```yaml
# openlineage.yml — in the working directory, ~/.openlineage/, or wherever OPENLINEAGE_CONFIG points
transport:
  type: http
  url: https://lineage.example.com
  compression: gzip
  auth: { type: api_key }      # apiKey from OPENLINEAGE__TRANSPORT__AUTH__APIKEY
  retry: { total: 3 }
tags:
  job: { team: data-platform }
```

## Where it looks

1. `OPENLINEAGE_DISABLED=true` — nothing is sent; everything else is ignored.
2. The file: `$OPENLINEAGE_CONFIG`, else `./openlineage.yml`, else `~/.openlineage/openlineage.yml`.
3. `OPENLINEAGE__…` variables, merged under the file: the file wins key by key, variables fill in
   what it leaves out (handy for secrets).
4. `OPENLINEAGE_URL` (+ `OPENLINEAGE_ENDPOINT`, `OPENLINEAGE_API_KEY`) when no transport type is
   configured; with a `composite` transport whose `transports` is a map, it is added as a child
   named `default_http` (unless one has that name already).
5. Nothing at all: events go to the console (standard error), with a warning.

`Client::from_file(path)` reads that file instead of step 2's lookup, for an application with its
own configuration directory; a missing file is an error, never a fallback. Steps 1, 3 and 4 apply
as above.

The client logs one `info` line naming the source and the destination (credentials, query and
fragment removed). Files over 1 MiB are refused, and so are YAML alias bombs.

### Variables

`OPENLINEAGE__A__B=value` sets `a.b`: segments are lower-cased, and values that parse as JSON
objects, arrays, booleans or null are used as such; everything else, numbers included, stays text
(`apiKey=0123` keeps its zero). A shallower variable replaces deeper ones.

```sh
OPENLINEAGE__TRANSPORT__TYPE=http
OPENLINEAGE__TRANSPORT__URL=https://lineage.example.com
OPENLINEAGE__TRANSPORT__AUTH='{"type":"api_key","apiKey":"…"}'
```

## Transports

### `http`

| Key | Default | |
|---|---|---|
| `url` | required | `http://` or `https://` |
| `endpoint` | `api/v1/lineage` | joined to `url` |
| `timeout` | `5` | seconds per request |
| `compression` | none | `gzip` |
| `custom_headers` | | map of extra headers |
| `auth` | none | see below |
| `retry.total` | `5` | retries after the first attempt, at most 20 |
| `retry.backoff_factor` | `0.3` | seconds, doubled per retry |
| `retry.status_forcelist` | `[500, 502, 503, 504]` | retried statuses (408 and 429 always are) |
| `sslContext.caCertPath` | | PEM CA to trust in addition to the system roots |
| `sslContext.clientCertPath`, `clientKeyPath` | | mTLS identity |
| `verify` | `true` | `false` is refused: trust your CA with `caCertPath` instead |

`async_http` is accepted as `http`. On either, `max_queue_size` sets the `spawn_emit` queue capacity.

`auth`:

```yaml
auth: { type: api_key, apiKey: … }        # Authorization: Bearer …
auth:                                       # API key exchanged for a JWT, refreshed before expiry
  type: jwt
  apiKey: …
  tokenEndpoint: https://iam.example.com/token
  # tokenFields: [token, access_token]  expiresInField: expires_in  tokenRefreshBuffer: 120
  # grantType: urn:ietf:params:oauth:grant-type:jwt-bearer  responseType: token
auth:                                       # OAuth2 client credentials
  type: oauth2
  clientId: …
  clientSecret: …
  tokenEndpoint: https://idp.example.com/oauth2/token
  scope: lineage.write                      # optional
  clientAuthMethod: client_secret_basic     # or client_secret_post
```

Keys are accepted in camelCase, snake_case and lower case (`apiKey`, `api_key`, `apikey`).

### `console`, `file`, `noop`

```yaml
transport: { type: console }                # one JSON line per event on stderr
transport: { type: file, log_file_path: /var/log/lineage.jsonl, append: true }
transport: { type: file, log_file_path: /var/log/lineage/event }  # event-20261202-101112.123456.json each
transport: { type: noop }
```

The console uses standard error, as the Python and Java clients' do, so a program's own output
stays parseable. For standard output, use `file` with `log_file_path: /dev/stdout`.

### `composite`

```yaml
transport:
  type: composite
  continue_on_failure: true    # default; false stops at the first failure
  continue_on_success: true    # default; false makes it a fallback chain
  sort_transports: false       # true orders children by descending `priority`
  transports:
    marquez: { type: http, url: https://marquez.internal }
    audit: { type: file, log_file_path: /var/log/lineage.jsonl, append: true }
```

By default an event counts as delivered when at least one child took it; failing children are
logged by name. With `continue_on_failure: false` the first failure fails the emit — and is not
retried when an earlier child already took the event, so no child gets it twice.

### `kafka` (feature `kafka`)

```yaml
transport:
  type: kafka
  topic: openlineage.events
  messageKey: optional-fixed-key
  config:
    bootstrap.servers: broker-1:9092,broker-2:9092
    compression.type: lz4           # gzip, snappy, lz4
    linger.ms: 5
    security.protocol: SASL_SSL     # PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
    sasl.mechanism: SCRAM-SHA-512   # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER
    sasl.username: …
    sasl.password: …
    ssl.ca.location: /etc/kafka/ca.pem
```

`config` takes the connection and producer properties of Kafka's Java client and of librdkafka, by
either name. They are checked when the client is built, without a connection: an unknown or
unsupported one is an error that names it, and suggests the closest name. `acks` is `all` unless
set.

Without `messageKey`, keys follow the Python client: `run:{namespace}/{name}` of the root job (else
the parent, else the job itself), `job:…` and `dataset:…`. A topic that does not exist yet is
created on first use when the broker allows it.

Python-only transports (`transform`, `msk_iam`, `datadog`, `gcplineage`, `amazon_datazone`, class
paths) are refused by name.

## Tags, facets and filters

```yaml
tags:
  job: { team: data-platform }           # job `tags` facet, source USER
  run: { cost_center: "4711" }           # run `tags` facet, source USER
facets:
  environment_variables: [AIRFLOW_ENV]   # environmentVariables run facet, set ones only
filters:                                 # drop run events of matching jobs
  - { type: exact, match: noisy_job }
  - { type: regex, regex: "tmp_.*" }     # matched from the start of the job name
```

Every run event also carries the tag `openlineage_client_version` (source `OPENLINEAGE_CLIENT`).

## In code

```rust
let client = Client::builder()
    .url("https://lineage.example.com")
    .api_key(key)                         // &str, String or SecretString
    .producer("https://github.com/acme/etl")
    .retry(RetryPolicy::default().attempts(3))
    .queue_capacity(1_000)
    .build()?;

let client = Client::builder()
    .transport(HttpTransport::builder(url).oauth2(id, secret, token_url).gzip().build()?)
    .build()?;
```

A transport of your own is one method:

```rust
#[rustlineage::async_trait]
impl Transport for MyQueue {
    async fn send(&self, event: &Event) -> rustlineage::Result<()> { /* … */ }
}
```

## Checking where events go

The client says what it resolved, so an application can enforce its own rules at startup:

```rust
let client = Client::from_env()?;
if client.destination().plaintext() {     // http:// or Kafka without TLS, to a non-loopback host
    return Err("refusing to send lineage unencrypted".into());
}
tracing::info!(source = %client.source(), destination = %client.destination());
```

`destination()` is a `Destination` (`Http`, `Kafka`, `File`, `Console`, `Composite`, `Disabled`,
`Custom`) without credentials; `source()` is the file, the environment, code or the defaults. A
custom transport reports its type name, or what its `Transport::destination` returns.

## Errors

Every configuration error names its origin and key, and never echoes a secret:

```text
configuration error in ./openlineage.yml at `transport.verify`: turning TLS verification off is not supported; trust a private CA with sslContext.caCertPath
configuration error in OPENLINEAGE__ variables at `transport.type`: unknown transport "htp"; expected http, console, file, composite, kafka or noop
```
