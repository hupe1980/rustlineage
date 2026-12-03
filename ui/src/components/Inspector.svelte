<!-- The selected job or dataset: what it is, what it reads and writes, its runs or its columns. -->
<script lang="ts">
  import StateChip from "./StateChip.svelte";
  import Sql from "./Sql.svelte";
  import Facets from "./Facets.svelte";
  import { ago, duration } from "../lib/format";
  import { href, nodeHref } from "../lib/route";
  import { safeUrl } from "../lib/safe";
  import type { Dataset, Job, NodeRef } from "../lib/types";

  let { kind, detail }: { kind: "job" | "dataset"; detail: Job | Dataset } = $props();

  const RUNS = 30;
  const facets = $derived(detail.facets as Record<string, any>);
  const doc = $derived(typeof facets.documentation?.description === "string" ? facets.documentation.description : null);
  const sql = $derived(typeof facets.sql?.query === "string" ? facets.sql.query : null);
  const jobType = $derived(facets.jobType && typeof facets.jobType === "object" ? facets.jobType : null);
  const source = $derived(facets.sourceCodeLocation && typeof facets.sourceCodeLocation === "object" ? facets.sourceCodeLocation : null);
  const sourceUrl = $derived(safeUrl(source?.url));
  const fields = $derived(
    Array.isArray(facets.schema?.fields)
      ? (facets.schema.fields as any[]).filter((f) => f && typeof f.name === "string")
      : [],
  );
  const job = $derived(kind === "job" ? (detail as Job) : null);
  const dataset = $derived(kind === "dataset" ? (detail as Dataset) : null);
  const text = (v: unknown) => (typeof v === "string" ? v : "");
</script>

{#snippet refs(title: string, list: NodeRef[], of: "job" | "dataset")}
  <section>
    <h3 class="section-title">{title} <span class="count num">{list.length}</span></h3>
    {#if list.length}
      <ul class="refs">
        {#each list as r (r.namespace + "\u0000" + r.name)}
          <li>
            <a href={nodeHref(of, r.namespace, r.name)} title={`${r.namespace}/${r.name}`}>
              <span class="kind" aria-hidden="true">{of === "job" ? "⚙︎" : "▤"}</span>
              <span class="ref-name">{r.name}</span>
              <span class="ref-ns muted">{r.namespace}</span>
            </a>
          </li>
        {/each}
      </ul>
    {:else}
      <p class="muted none">None seen.</p>
    {/if}
  </section>
{/snippet}

<article class="inspector" aria-label={`${kind} ${detail.namespace}/${detail.name}`}>
  <header>
    <p class="eyebrow muted">{kind === "job" ? "Job" : "Dataset"} · <span class="mono">{detail.namespace}</span></p>
    <h2>{detail.name}</h2>
    <div class="meta">
      {#if job}<StateChip state={job.latestRun?.state} />{/if}
      {#if jobType}
        <span class="tag">{[text(jobType.integration), text(jobType.jobType), text(jobType.processingType)].filter(Boolean).join(" · ")}</span>
      {/if}
      <span class="muted">Updated {ago(detail.updated)}</span>
    </div>
    {#if doc}<p class="doc">{doc}</p>{/if}
    {#if source}
      <p class="source">
        {#if sourceUrl}<a href={sourceUrl} target="_blank" rel="noopener noreferrer">{text(source.path) || sourceUrl} ↗</a>{:else}<span class="mono">{text(source.path) || text(source.url)}</span>{/if}
      </p>
    {/if}
  </header>

  {#if job}
    {@render refs("Reads", job.inputs, "dataset")}
    {@render refs("Writes", job.outputs, "dataset")}
    <section>
      <h3 class="section-title">Runs <span class="count num">{job.runs.length}</span></h3>
      {#if job.runs.length}
        <table class="runs">
          <thead><tr><th scope="col">State</th><th scope="col">Started</th><th scope="col">Took</th></tr></thead>
          <tbody>
            {#each job.runs.slice(0, RUNS) as run (run.id)}
              <tr>
                <td><a href={href({ view: "run", id: run.id })} aria-label={`Run ${run.id}`}><StateChip state={run.state} /></a></td>
                <td title={run.started ?? ""}>{ago(run.started ?? run.updated)}</td>
                <td class="num">{run.ended ? duration(run.started, run.ended) : run.state === "FAIL" || run.state === "ABORT" ? "—" : "running"}</td>
              </tr>
            {/each}
          </tbody>
        </table>
        {#if job.runs.length > RUNS}<p class="muted">The {RUNS} most recent of {job.runs.length}.</p>{/if}
      {:else}
        <p class="muted none">No runs yet.</p>
      {/if}
    </section>
    {#if sql}
      <section>
        <h3 class="section-title">SQL</h3>
        <Sql {sql} />
      </section>
    {/if}
  {/if}

  {#if dataset}
    {#if fields.length}
      <section>
        <h3 class="section-title">Schema <span class="count num">{fields.length}</span></h3>
        <table class="schema">
          <thead><tr><th scope="col">Column</th><th scope="col">Type</th></tr></thead>
          <tbody>
            {#each fields as f (f.name)}
              <tr>
                <td>
                  <code>{f.name}</code>
                  {#if typeof f.description === "string"}<div class="muted desc">{f.description}</div>{/if}
                  {#each dataset.columns[f.name] ?? [] as c, i (i)}
                    <a class="col" href={nodeHref("dataset", c.namespace, c.name)} title={`From ${c.namespace}/${c.name}.${c.field}`}><span aria-hidden="true">←</span> <code>{c.name}.{c.field}</code></a>
                  {/each}
                </td>
                <td class="mono muted type">{text(f.type)}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </section>
    {/if}
    {@render refs("Written by", dataset.producers, "job")}
    {@render refs("Read by", dataset.consumers, "job")}
  {/if}

  <section>
    <h3 class="section-title">Other facets</h3>
    <Facets facets={detail.facets} skip={["documentation", "sql", "jobType", "sourceCodeLocation", "schema", "columnLineage"]} />
  </section>
</article>

<style>
  .inspector {
    display: grid;
    gap: var(--s5);
    padding: var(--s5);
    align-content: start;
  }
  header {
    display: grid;
    gap: var(--s2);
  }
  .eyebrow {
    margin: 0;
    font-size: 12px;
  }
  h2 {
    margin: 0;
    font: 600 20px/1.2 var(--display);
    overflow-wrap: anywhere;
  }
  .meta {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    align-items: center;
  }
  .tag {
    font-size: 12px;
    padding: 2px 8px;
    border-radius: 999px;
    background: var(--fill);
  }
  .doc,
  .source {
    margin: 0;
    color: var(--text-2);
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  section h3 {
    display: flex;
    gap: var(--s2);
  }
  .count {
    color: var(--muted);
  }
  .none {
    margin: 0;
  }
  .refs {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: 2px;
  }
  .refs a {
    display: grid;
    grid-template-columns: 18px 1fr;
    column-gap: var(--s2);
    padding: 6px var(--s2);
    border-radius: var(--r-sm);
    color: var(--text);
  }
  .refs a:hover {
    background: var(--fill);
    text-decoration: none;
  }
  .kind {
    grid-row: span 2;
    color: var(--muted);
  }
  .ref-name {
    font-weight: 500;
    overflow-wrap: anywhere;
  }
  .ref-ns {
    font-size: 11px;
    overflow-wrap: anywhere;
  }
  table {
    width: 100%;
    border-collapse: collapse;
  }
  th {
    text-align: left;
    font-weight: 500;
    color: var(--muted);
    font-size: 11px;
    padding: 0 var(--s2) var(--s1) 0;
  }
  td {
    padding: 5px var(--s2) 5px 0;
    border-top: 0.5px solid var(--separator);
    vertical-align: top;
  }
  .runs a:hover {
    text-decoration: none;
    filter: brightness(1.1);
  }
  .desc {
    font-size: 11px;
  }
  .col {
    display: block;
    font-size: 11px;
    overflow-wrap: anywhere;
  }
  .type {
    white-space: nowrap;
    text-align: right;
    padding-right: 0;
  }
</style>
