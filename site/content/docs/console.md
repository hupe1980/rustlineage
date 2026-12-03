+++
title = "The console"
description = "The web console of rustlineage serve: an overview of every job's latest run, the lineage graph around any job or dataset down to columns, runs with their errors, and events as they arrive."
weight = 3
+++

The console is at `/ui/`; `rustlineage serve` also redirects `/` there. It reads the same API any
client does, so it shows exactly what the server knows — nothing is stored in the browser beyond
your theme and, for a server with a token, the token for this tab.

To look around before you send anything, start the server with a week of demo data — a small shop
pipeline from Postgres through a lake to a dashboard, one mart failing today:

```sh
rustlineage serve --demo
# console:  http://127.0.0.1:5000/ui/
```

## Overview

Every job with its latest run — failures first, then what is running — and every dataset, grouped
by namespace. Counts at the top total each state. Each namespace
loads its 200 most recently updated jobs and datasets; *Show more* loads the next 200.

<figure class="shot">
<a href="../../screenshots/overview.webp" aria-label="Open the full-size screenshot: The overview: seven jobs sorted with the failed one first, then the running ones, each with how long its last run took and when; beside them the datasets of each namespace">
<picture>
<source srcset="../../screenshots/overview-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/overview.webp" alt="The overview: seven jobs sorted with the failed one first, then the running ones, each with how long its last run took and when; beside them the datasets of each namespace" width="2880" height="1800" loading="lazy" decoding="async">
</picture>
</a>
</figure>

## A job or a dataset

Click any name, or press <kbd>/</kbd> and type part of one. The page shows the lineage graph around
it on the left, upstream to the left, and what it is on the right:

- **a job**: its documentation and source, the datasets it reads and writes, its last 30 runs with
  their state and duration, and its SQL;
- **a dataset**: its schema with descriptions, where each column comes from, and the jobs that write
  and read it.

Every facet the page does not show by name is listed under *Other facets* as JSON.

<figure class="shot">
<a href="../../screenshots/job.webp" aria-label="Open the full-size screenshot: The failed job customer_ltv: its graph from stg_orders through the staging table to the mart it writes, with its documentation, source, runs and SQL beside it">
<picture>
<source srcset="../../screenshots/job-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/job.webp" alt="The failed job customer_ltv: its graph from stg_orders through the staging table to the mart it writes, with its documentation, source, runs and SQL beside it" width="2880" height="1800" loading="lazy" decoding="async">
</picture>
</a>
</figure>

The graph shows each job's latest run as a coloured bar, a symbol and a word — ✓ Complete,
✕ Failed, ■ Aborted, ◐ Running — so it reads the same without colour. Choose *Upstream*,
*Downstream* or *Both* and how many hops deep; *Columns* switches a dataset's graph to column
lineage.

<figure class="shot">
<a href="../../screenshots/columns.webp" aria-label="Open the full-size screenshot: Column lineage of marts/daily_revenue: each column traced back through staging/orders to the raw tables">
<picture>
<source srcset="../../screenshots/columns-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/columns.webp" alt="Column lineage of marts/daily_revenue: each column traced back through staging/orders to the raw tables" width="2880" height="1800" loading="lazy" decoding="async">
</picture>
</a>
</figure>

| Key | Does |
|---|---|
| <kbd>/</kbd> or <kbd>⌘</kbd>/<kbd>Ctrl</kbd> <kbd>K</kbd> | search jobs and datasets |
| <kbd>Tab</kbd>, <kbd>Enter</kbd> | walk the graph's nodes, open one |
| drag, scroll; arrow keys when the graph has focus | pan the graph |
| <kbd>+</kbd> <kbd>−</kbd>, <kbd>⌘</kbd>/<kbd>Ctrl</kbd> + scroll | zoom |
| <kbd>0</kbd> | fit the whole graph |

A large graph opens at a readable size, centred on the node you asked for. The server caps a graph
(1,000 nodes unless configured otherwise); when it does, the page says so — lower the depth or pick one direction.

## A run

Open a run from a job's history: when it started and ended, what it was scheduled for, its parent
run, what it read and wrote, the error with its stack trace when it failed, and every event it sent
as raw JSON — the last 200 of them.

<figure class="shot">
<a href="../../screenshots/run.webp" aria-label="Open the full-size screenshot: The failed run of customer_ltv: its times, the parent Airflow run, the SQL error with its stack trace, the dataset it read and its two events">
<picture>
<source srcset="../../screenshots/run-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/run.webp" alt="The failed run of customer_ltv: its times, the parent Airflow run, the SQL error with its stack trace, the dataset it read and its two events" width="2880" height="1800" loading="lazy" decoding="async">
</picture>
</a>
</figure>

## Live

The strip at the bottom shows whether the console is connected and the latest event. Open it for the
last 50. The page you are on refreshes when an event touches something on it. After a lost
connection the console resumes where it stopped; if the server dropped events in between, it says
how many.

## With a token

A server started with `--token` serves the console's files to anyone — they hold no data — and asks
for the token on the first request that needs it. The token is kept for this tab only, sent only as
the `Authorization` header, never put in a link; a wrong one is forgotten and asked for again.

## Behind a proxy or inside your service

The console uses relative addresses only, so it works under any prefix: mount
`lineage.router()` at `/lineage` and the console is at `/lineage/ui/`. It ships inside the binary
and the crate with the `ui` feature (part of `cli`); a build without it serves the API alone.

The console renders everything producers send as text — a facet cannot inject markup or a script,
and only `http(s)` links become links. Its files carry a content security policy that allows this
server only and forbids framing.

## From source

```sh
just ui        # build ui/dist, which cargo build embeds
just ui-dev    # hot reload against `just serve --demo`
just shots     # the screenshots on this page
```
