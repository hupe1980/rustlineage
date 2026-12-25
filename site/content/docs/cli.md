+++
title = "Command line"
description = "rustlineage serve, graph, tail and check: run a lineage server, see what a table depends on, watch events arrive, validate event files."
weight = 8
+++

```bash
brew install hupe1980/tap/rustlineage          # macOS (Apple silicon) and Linux
cargo install rustlineage --features cli       # anywhere else, from source
```

Release archives for Linux (static, x86_64 and arm64) and macOS (arm64) are on the
[releases page](https://github.com/hupe1980/rustlineage/releases). With Homebrew,
`brew services start rustlineage` keeps a server running on port 5000, with its events in
`$(brew --prefix)/var/rustlineage`.

Colours follow the terminal: off when output is not a terminal or `NO_COLOR` is set. Text that
comes from events is printed with control characters escaped, so an event cannot drive your
terminal.

## `rustlineage serve`

Run a [lineage server](@/docs/server.md), with the [console](@/docs/console.md) at `/ui/`.

```bash
rustlineage serve                               # memory, http://127.0.0.1:5000
rustlineage serve --demo                        # a week of demo lineage, to look around
rustlineage serve --store lineage.jsonl         # keep events in a file
rustlineage serve --addr 0.0.0.0:5000 --token "$TOKEN"
```

| Option | |
|---|---|
| `--addr` | where to listen; `127.0.0.1:5000` by default |
| `--store FILE` | keep events in this JSON lines file, created if missing |
| `--sync` | sync the store to disk after every event or batch |
| `--demo` | start with a week of a demo pipeline's lineage, in memory (not with `--store`) |
| `--token`, `RUSTLINEAGE_TOKEN` | require `Authorization: Bearer <token>` on every route but `/healthz`, `/` (a redirect) and the console's files, which hold no data |

Bound beyond loopback without a token, it warns: anyone who can reach it can read and write
lineage. Producers send the token as their API key (`OPENLINEAGE_API_KEY`). Ctrl-C stops it
cleanly; every acknowledged event is already in the store.

## `rustlineage graph`

Show what feeds a dataset or job, and what depends on it: before you change a table, or when one is
wrong.

```text
$ rustlineage graph staging/orders
staging/orders  dataset in s3://shop-lake
upstream
└─ stg_orders  job in shop  COMPLETE
   └─ raw/orders  dataset in s3://shop-lake
      └─ extract_orders  job in shop  COMPLETE
         └─ shop.public.orders  dataset in postgres://shop-db:5432
downstream
├─ customer_ltv  job in shop  FAIL
│  └─ marts/customer_ltv  dataset in s3://shop-lake
└─ daily_revenue  job in shop  COMPLETE
   └─ marts/daily_revenue  dataset in s3://shop-lake
      └─ sales_dashboard_refresh  job in bi  START
         └─ dashboards/sales  dataset in superset://bi
```

| Option | |
|---|---|
| `--url`, `--token` | the server, as for [`tail`](#rustlineage-tail) |
| `--file FILE` | read a file of events instead, such as the client's file transport writes; it is neither changed nor locked |
| `--direction` | `upstream`, `downstream` or `both` (default) |
| `--depth N` | hops to follow, 20 by default and at most |
| `--columns` | follow a dataset's columns |
| `--format` | `tree` (default), `mermaid` for a diagram in Markdown, `json` |
| `--namespace`, `--type` | pick one when several have the name |

Part of a name is enough when only one job or dataset has it; otherwise the candidates are listed
and it exits 1.

```bash
rustlineage graph staging/orders --direction downstream --format mermaid >> pull-request.md
```

## `rustlineage tail`

Follow a server's events live.

```text
$ rustlineage tail
following http://127.0.0.1:5000 (Ctrl-C to stop)
10:00:00  START     analytics/daily_sales  postgres://db:5432/shop.public.orders → ·  run …2c3d4e5f
10:04:12  COMPLETE  analytics/daily_sales  postgres://db:5432/shop.public.orders → s3://lake/marts/daily_sales  run …2c3d4e5f
```

| Option | |
|---|---|
| `--url`, `OPENLINEAGE_URL` | the server; `http://127.0.0.1:5000` by default |
| `--token`, `RUSTLINEAGE_TOKEN` | its token |
| `--after N` | start after sequence number N instead of now; `0` replays the recent events |
| `--json` | print each event's JSON on one line, for `jq` |

One line per event: time, state, job, inputs → outputs (two shown, then a count), the run id's end.

It reconnects when the server goes away and resumes where it stopped.

## `rustlineage check`

Check events against the OpenLineage spec.

```text
$ rustlineage check events.jsonl
✓ events.jsonl:1  START analytics/daily_sales
✗ events.jsonl:2  COMPLETE analytics/daily_sales
    producer  "etl" is not an absolute URI
    outputs[0].facets.schema._schemaURL  is missing
1 valid, 1 invalid
```

It reads files, or standard input without one (or with `-`): a single event, an array of events, or
JSON lines. It exits 1 when any event has a problem or no event was found, so it fits a CI step.
`--quiet` prints only the events with problems.
