+++
title = "Documentation"
description = "How to report OpenLineage events from Rust, test them, and collect and explore them with the rustlineage server and console."
sort_by = "weight"
template = "docs-section.html"
page_template = "docs-page.html"
+++

rustlineage is [OpenLineage](https://openlineage.io) for Rust, in three parts you can use alone or
together: a typed **model** of events and facets, a **client** that sends them from your jobs, and
a **server** with a **console** that collects them from any producer and shows what feeds what.

Start with [Getting started](@/docs/getting-started.md): a first run reported and visible in the
console in five minutes. Before you rely on it in production, read [Delivery](@/docs/delivery.md)
— it is why lineage never breaks a job — and [Security](@/docs/security.md). The API reference is
on [docs.rs](https://docs.rs/rustlineage).
