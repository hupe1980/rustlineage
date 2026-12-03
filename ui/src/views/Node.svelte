<!-- A job or dataset: its lineage graph, and what it is beside it. -->
<script lang="ts">
  import { get, seg, ApiError } from "../lib/api";
  import { refreshing } from "../lib/refresh.svelte";
  import Graph from "../components/Graph.svelte";
  import Inspector from "../components/Inspector.svelte";
  import type { Route } from "../lib/route";
  import type { Dataset, Graph as LineageGraph, Job } from "../lib/types";

  let { route }: { route: Extract<Route, { view: "node" }> } = $props();

  let graph = $state<LineageGraph | null>(null);
  let detail = $state<Job | Dataset | null>(null);
  let failed: { status: number; message: string } | null = $state(null);
  let ticket = 0;

  async function load(): Promise<void> {
    const { kind, namespace, name, direction, depth, columns } = route;
    const mine = ++ticket;
    const query = new URLSearchParams({ type: kind, namespace, name, direction, depth: String(depth), columns: String(columns) });
    const path = `/namespaces/${seg(namespace)}/${kind === "job" ? "jobs" : "datasets"}/${seg(name)}`;
    try {
      const [g, d] = await Promise.all([get<LineageGraph>(`/lineage?${query}`), get<Job | Dataset>(path)]);
      if (mine !== ticket) return;
      graph = g;
      detail = d;
      failed = null;
    } catch (e) {
      if (mine !== ticket) return;
      failed = { status: e instanceof ApiError ? e.status : 0, message: e instanceof Error ? e.message : String(e) };
    }
  }

  // Refresh when a live event touches anything on screen.
  refreshing(load, () => {
    const ids = new Set((graph?.nodes ?? []).map((n) => (n.type === "column" ? `dataset:${n.namespace}:${n.name}` : n.id)));
    ids.add(`${route.kind}:${route.namespace}:${route.name}`);
    return (touched) => touched.some((t) => ids.has(t));
  });
</script>

<div class="node-view">
  {#if failed && !detail}
    <div class="missing">
      {#if failed.status === 404}
        <h1>Not seen yet</h1>
        <p class="muted">No {route.kind} <span class="mono">{route.namespace}/{route.name}</span> has been reported to this server.</p>
      {:else}
        <h1>Could not load</h1>
        <p class="muted" role="alert">{failed.message}</p>
        <button class="btn" onclick={load}>Try again</button>
      {/if}
      <a class="btn" href="#/">Overview</a>
    </div>
  {:else}
    <div class="graph-pane">
      {#if graph}
        <Graph {graph} {route} />
      {:else}
        <div class="loading" aria-busy="true" aria-label="Loading graph"><span class="skeleton" style="width: 30%"></span></div>
      {/if}
    </div>
    <div class="inspector-pane">
      {#if detail}
        <Inspector kind={route.kind} {detail} />
      {:else}
        <div class="loading" aria-busy="true" aria-label="Loading details"><span class="skeleton" style="width: 60%"></span></div>
      {/if}
    </div>
  {/if}
</div>

<style>
  .node-view {
    display: grid;
    grid-template-columns: minmax(0, 1fr) minmax(320px, 400px);
    height: 100%;
    min-height: 0;
  }
  .graph-pane {
    min-height: 0;
    min-width: 0;
  }
  .inspector-pane {
    border-left: 0.5px solid var(--separator);
    background: var(--surface);
    overflow: auto;
    min-height: 0;
  }
  @media (max-width: 860px) {
    .node-view {
      grid-template-columns: 1fr;
      grid-template-rows: 55% auto;
      overflow: auto;
    }
    .inspector-pane {
      border-left: 0;
      border-top: 0.5px solid var(--separator);
      overflow: visible;
    }
  }
  .loading {
    padding: var(--s5);
  }
  .missing {
    grid-column: 1 / -1;
    display: grid;
    gap: var(--s3);
    justify-items: start;
    padding: var(--s6);
    max-width: 640px;
  }
  .missing h1 {
    margin: 0;
    font: 700 22px var(--display);
  }
  .missing p {
    margin: 0;
  }
</style>
