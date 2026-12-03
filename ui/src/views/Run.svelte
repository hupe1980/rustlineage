<!-- One run: how it went, what it read and wrote, and every event it sent. -->
<script lang="ts">
  import { get, ApiError } from "../lib/api";
  import { refreshing } from "../lib/refresh.svelte";
  import { ago, duration, when } from "../lib/format";
  import { href, nodeHref } from "../lib/route";
  import StateChip from "../components/StateChip.svelte";
  import Json from "../components/Json.svelte";
  import Facets from "../components/Facets.svelte";
  import type { NodeRef, Run } from "../lib/types";

  let { id }: { id: string } = $props();
  const EVENTS = 200;

  let run = $state<Run | null>(null);
  let failed: { status: number; message: string } | null = $state(null);
  let ticket = 0;

  async function load(): Promise<void> {
    const mine = ++ticket;
    try {
      const r = await get<Run>(`/runs/${encodeURIComponent(id)}`);
      if (mine !== ticket) return;
      run = r;
      failed = null;
    } catch (e) {
      if (mine !== ticket) return;
      failed = { status: e instanceof ApiError ? e.status : 0, message: e instanceof Error ? e.message : String(e) };
    }
  }
  refreshing(load, () => {
    const job = run ? `job:${run.job.namespace}:${run.job.name}` : null;
    return (touched) => job !== null && touched.includes(job);
  });

  const facets = $derived((run?.facets ?? {}) as Record<string, any>);
  const error = $derived(facets.errorMessage && typeof facets.errorMessage === "object" ? facets.errorMessage : null);
  const nominal = $derived(facets.nominalTime && typeof facets.nominalTime === "object" ? facets.nominalTime : null);
  const parent = $derived(facets.parent && typeof facets.parent === "object" ? facets.parent : null);
  const text = (v: unknown) => (typeof v === "string" ? v : "");
</script>

{#snippet refs(title: string, list: NodeRef[])}
  <div>
    <h3 class="section-title">{title}</h3>
    {#if list.length}
      <ul class="refs">
        {#each list as r (r.namespace + "\u0000" + r.name)}
          <li><a href={nodeHref("dataset", r.namespace, r.name)} title={`${r.namespace}/${r.name}`}>{r.name}</a> <span class="muted">{r.namespace}</span></li>
        {/each}
      </ul>
    {:else}
      <p class="muted">None.</p>
    {/if}
  </div>
{/snippet}

<div class="run-view">
  {#if failed && !run}
    <h1>{failed.status === 404 ? "No such run" : "Could not load"}</h1>
    <p class="muted" role="alert">{failed.status === 404 ? `No run ${id} has been reported to this server.` : failed.message}</p>
    <a class="btn" href="#/">Overview</a>
  {:else if !run}
    <div class="card" aria-busy="true" aria-label="Loading"><span class="skeleton" style="width: 50%"></span></div>
  {:else}
    <header>
      <p class="muted eyebrow">Run · <span class="mono">{run.id}</span></p>
      <h1><a href={nodeHref("job", run.job.namespace, run.job.name)}>{run.job.name}</a></h1>
      <div class="meta">
        <StateChip state={run.state} />
        <span class="muted">{run.job.namespace}</span>
      </div>
    </header>

    <dl class="facts card">
      <div><dt>Started</dt><dd title={run.started ?? ""}>{when(run.started)}</dd></div>
      <div><dt>Ended</dt><dd title={run.ended ?? ""}>{run.ended ? when(run.ended) : "—"}</dd></div>
      <div><dt>Took</dt><dd class="num">{run.ended ? duration(run.started, run.ended) : `running for ${duration(run.started, new Date().toISOString())}`}</dd></div>
      {#if nominal}<div><dt>Scheduled for</dt><dd>{when(text(nominal.nominalStartTime))}</dd></div>{/if}
      {#if parent?.job}
        <div>
          <dt>Parent</dt>
          <dd>
            {#if run.parent}<a href={href({ view: "run", id: run.parent })}>{text(parent.job.name)}</a>{:else}{text(parent.job.name)}{/if}
            <span class="muted">{text(parent.job.namespace)}</span>
          </dd>
        </div>
      {/if}
    </dl>

    {#if error}
      <section class="error card" aria-labelledby="error-title">
        <h2 id="error-title"><span aria-hidden="true">✕</span> {text(error.message) || "Failed"}</h2>
        {#if text(error.programmingLanguage)}<p class="muted">{text(error.programmingLanguage)}</p>{/if}
        {#if text(error.stackTrace)}<pre class="mono trace">{text(error.stackTrace)}</pre>{/if}
      </section>
    {/if}

    <section class="io card">
      {@render refs("Read", run.inputs)}
      {@render refs("Wrote", run.outputs)}
    </section>

    <section class="card">
      <h2 class="section-title">Events <span class="num">{run.events.length}</span></h2>
      <ol class="events">
        {#each run.events.slice(-EVENTS) as e (e.seq)}
          <li>
            <details>
              <summary>
                <StateChip state={e.eventType} />
                <span class="num">{when(e.eventTime)}</span>
                <span class="muted">{ago(e.eventTime)} · #{e.seq}</span>
              </summary>
              <Json value={e.event} />
            </details>
          </li>
        {/each}
      </ol>
      {#if run.events.length > EVENTS}<p class="muted">The last {EVENTS} of {run.events.length} events.</p>{/if}
    </section>

    <section class="card">
      <h2 class="section-title">Other run facets</h2>
      <Facets facets={run.facets} skip={["errorMessage", "nominalTime", "parent"]} />
    </section>
  {/if}
</div>

<style>
  .run-view {
    display: grid;
    gap: var(--s4);
    padding: var(--s5);
    max-width: 960px;
    margin: 0 auto;
    align-content: start;
  }
  header {
    display: grid;
    gap: var(--s2);
  }
  .eyebrow {
    margin: 0;
    font-size: 12px;
    overflow-wrap: anywhere;
  }
  h1 {
    margin: 0;
    font: 700 24px/1.2 var(--display);
    overflow-wrap: anywhere;
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
  }
  .meta {
    display: flex;
    gap: var(--s2);
    align-items: center;
  }
  .facts {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
    gap: var(--s3);
    margin: 0;
  }
  dt {
    font-size: 11px;
    color: var(--muted);
  }
  dd {
    margin: 2px 0 0;
  }
  .error {
    border-left: 3px solid var(--fail);
  }
  .error h2 {
    margin: 0 0 var(--s2);
    font: 600 14px var(--font);
    color: var(--fail);
  }
  .error p {
    margin: 0 0 var(--s2);
  }
  .trace {
    margin: 0;
    padding: var(--s3);
    background: var(--surface-2);
    border-radius: var(--r-sm);
    white-space: pre-wrap;
    overflow: auto;
    max-height: 360px;
  }
  .io {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: var(--s5);
  }
  .refs {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: var(--s1);
  }
  .events {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: var(--s1);
  }
  summary {
    display: flex;
    gap: var(--s3);
    align-items: center;
    padding: 4px 0;
    cursor: default;
  }
  details[open] summary {
    margin-bottom: var(--s2);
  }
</style>
