+++
title = "Command line"
description = "rustlineage serve, tail and check: run a lineage server, watch events arrive, validate event files."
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
| `--sync` | sync the store to disk after every event |
| `--demo` | start with a week of a demo pipeline's lineage, in memory (not with `--store`) |
| `--token`, `RUSTLINEAGE_TOKEN` | require `Authorization: Bearer <token>` on every route but `/healthz`, `/` (a redirect) and the console's files, which hold no data |

Bound beyond loopback without a token, it warns: anyone who can reach it can read and write
lineage. Producers send the token as their API key (`OPENLINEAGE_API_KEY`). Ctrl-C stops it
cleanly; every acknowledged event is already in the store.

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
