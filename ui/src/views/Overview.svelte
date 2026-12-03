<!-- Everything at a glance: per namespace, its jobs by state and its datasets. -->
<script lang="ts">
  import { get, seg } from "../lib/api";
  import { ago, duration } from "../lib/format";
  import { href, nodeHref } from "../lib/route";
  import { refreshing } from "../lib/refresh.svelte";
  import StateChip from "../components/StateChip.svelte";
  import type { DatasetSummary, JobSummary, Namespace, Paged, State } from "../lib/types";

  const PAGE = 200;
  type Group = { ns: Namespace; jobs: Paged<JobSummary>; datasets: Paged<DatasetSummary> };
  let groups = $state<Group[] | null>(null);
  let failed = $state<string | null>(null);
  let more = $state<Record<string, number>>({});

  const rank: Record<string, number> = { FAIL: 0, ABORT: 1, RUNNING: 2, START: 2 };
  const order = (a: JobSummary, b: JobSummary) =>
    (rank[a.latestRun?.state ?? ""] ?? 3) - (rank[b.latestRun?.state ?? ""] ?? 3) || (b.updated ?? "").localeCompare(a.updated ?? "");

  async function load(): Promise<void> {
    try {
      const { namespaces } = await get<{ namespaces: Namespace[] }>("/namespaces");
      groups = await Promise.all(
        namespaces.map(async (ns) => {
          const limit = more[ns.name] ?? PAGE;
          const [jobs, datasets] = await Promise.all([
            ns.jobs ? get<Paged<JobSummary>>(`/namespaces/${seg(ns.name)}/jobs?limit=${limit}`) : { items: [], total: 0, offset: 0, limit },
            ns.datasets ? get<Paged<DatasetSummary>>(`/namespaces/${seg(ns.name)}/datasets?limit=${limit}`) : { items: [], total: 0, offset: 0, limit },
          ]);
          return { ns, jobs, datasets };
        }),
      );
      failed = null;
    } catch (e) {
      failed = e instanceof Error ? e.message : String(e);
    }
  }
  refreshing(load, () => () => true);

  const counts = $derived.by(() => {
    const c: Record<"fail" | "live" | "ok" | "other", number> = { fail: 0, live: 0, ok: 0, other: 0 };
    for (const g of groups ?? [])
      for (const j of g.jobs.items) {
        const s: State | undefined = j.latestRun?.state;
        if (s === "FAIL" || s === "ABORT") c.fail++;
        else if (s === "RUNNING" || s === "START") c.live++;
        else if (s === "COMPLETE") c.ok++;
        else c.other++;
      }
    return c;
  });
  const server = new URL("..", location.href).href.replace(/\/$/, "");
  function showMore(): void {
    for (const g of groups ?? []) more[g.ns.name] = (more[g.ns.name] ?? PAGE) + PAGE;
    load();
  }
  const jobs = $derived((groups ?? []).flatMap((g) => g.jobs.items).sort(order));
  const datasetCount = $derived((groups ?? []).reduce((n, g) => n + g.datasets.total, 0));
</script>

<div class="overview">
  {#if failed}
    <p class="error" role="alert">Could not load: {failed} <button class="btn" onclick={load}>Try again</button></p>
  {/if}
  {#if groups === null && !failed}
    <div class="card" aria-busy="true" aria-label="Loading">
      <span class="skeleton" style="width: 40%"></span><br /><span class="skeleton" style="width: 70%"></span>
    </div>
  {:else if groups && groups.length === 0}
    <section class="empty card">
      <h1>No lineage yet</h1>
      <p>Point any OpenLineage producer at this server — Airflow, Spark, dbt, the Python, Java or Rust client:</p>
      <pre class="mono">OPENLINEAGE_URL={server}</pre>
      <p class="muted">Or send one event by hand:</p>
      <pre class="mono">{`curl -X POST ${server}/api/v1/lineage -H 'content-type: application/json' -d '{
  "eventType": "COMPLETE", "eventTime": "${new Date().toISOString()}",
  "run": {"runId": "${crypto.randomUUID?.() ?? "01890000-0000-7000-8000-000000000000"}"},
  "job": {"namespace": "demo", "name": "hello"},
  "outputs": [{"namespace": "file", "name": "/tmp/hello.csv"}],
  "producer": "https://example.com", "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"}'`}</pre>
      <p class="muted">It shows up here as it arrives.</p>
    </section>
  {:else if groups}
    <header class="summary">
      <h1>Overview</h1>
      <p class="stats">
        <span class="state fail"><span aria-hidden="true">✕</span>{counts.fail} failing</span>
        <span class="state live"><span aria-hidden="true">◐</span>{counts.live} running</span>
        <span class="state ok"><span aria-hidden="true">✓</span>{counts.ok} complete</span>
        {#if counts.other}<span class="state none"><span aria-hidden="true">–</span>{counts.other} without runs</span>{/if}
      </p>
    </header>
    <div class="grid">
      <section class="card" aria-labelledby="jobs-title">
        <h2 id="jobs-title" class="section-title">Jobs <span class="num count">{jobs.length}</span></h2>
        {#if jobs.length}
          <table>
            <thead><tr><th scope="col">Last run</th><th scope="col">Job</th><th scope="col" class="right">Took</th><th scope="col" class="right">When</th></tr></thead>
            <tbody>
              {#each jobs as j (j.namespace + "\u0000" + j.name)}
                <tr>
                  <td>{#if j.latestRun}<a href={href({ view: "run", id: j.latestRun.id })} aria-label={`Latest run of ${j.name}: ${j.latestRun.state}`}><StateChip state={j.latestRun.state} /></a>{:else}<StateChip state={null} />{/if}</td>
                  <td>
                    <a class="name" href={nodeHref("job", j.namespace, j.name)}>{j.name}</a>
                    <span class="muted sub">{j.namespace}</span>
                  </td>
                  <td class="num muted right">{j.latestRun?.ended ? duration(j.latestRun.started, j.latestRun.ended) : ""}</td>
                  <td class="muted right nowrap">{ago(j.updated)}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {:else}
          <p class="muted">No jobs yet.</p>
        {/if}
      </section>
      <section class="card" aria-labelledby="datasets-title">
        <h2 id="datasets-title" class="section-title">Datasets <span class="num count">{datasetCount}</span></h2>
        {#each groups.filter((g) => g.datasets.items.length) as g (g.ns.name)}
          <h3 class="ns mono">{g.ns.name}</h3>
          <ul class="datasets">
            {#each g.datasets.items as d (d.name)}
              <li>
                <a href={nodeHref("dataset", d.namespace, d.name)}>{d.name}</a>
                <span class="muted when">{ago(d.updated)}</span>
              </li>
            {/each}
          </ul>
        {:else}
          <p class="muted">No datasets yet.</p>
        {/each}
      </section>
    </div>
    {#if groups.some((g) => g.jobs.total > g.jobs.items.length || g.datasets.total > g.datasets.items.length)}
      <button class="btn more" onclick={showMore}>Show more</button>
    {/if}
  {/if}
</div>

<style>
  .overview {
    display: grid;
    gap: var(--s4);
    padding: var(--s5);
    max-width: 1280px;
    margin: 0 auto;
  }
  h1 {
    margin: 0;
    font: 700 26px/1.2 var(--display);
  }
  .summary {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: var(--s3);
  }
  .stats {
    display: flex;
    flex-wrap: wrap;
    gap: var(--s2);
    margin: 0;
  }
  .grid {
    display: grid;
    grid-template-columns: minmax(0, 3fr) minmax(0, 2fr);
    gap: var(--s4);
    align-items: start;
  }
  @media (max-width: 900px) {
    .grid {
      grid-template-columns: 1fr;
    }
  }
  .count {
    color: var(--muted);
    margin-left: var(--s1);
  }
  a {
    color: var(--accent-ink);
    text-decoration: none;
  }
  a:hover {
    text-decoration: underline;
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
    padding: 0 var(--s3) var(--s1) 0;
  }
  td {
    padding: 7px var(--s3) 7px 0;
    border-top: 0.5px solid var(--separator);
    vertical-align: middle;
  }
  .right {
    text-align: right;
    padding-right: 0;
    padding-left: var(--s3);
  }
  .nowrap {
    white-space: nowrap;
  }
  .name {
    font-weight: 500;
    margin-right: var(--s2);
  }
  .sub {
    font-size: 12px;
  }
  .ns {
    margin: var(--s4) 0 var(--s1);
    font-weight: 600;
    color: var(--text-2);
  }
  .ns:first-of-type {
    margin-top: 0;
  }
  .datasets {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  .datasets li {
    display: flex;
    justify-content: space-between;
    gap: var(--s3);
    padding: 6px 0;
    border-top: 0.5px solid var(--separator);
  }
  .datasets a {
    overflow-wrap: anywhere;
  }
  .when {
    white-space: nowrap;
    font-size: 12px;
  }
  .more {
    justify-self: center;
  }
  .empty {
    display: grid;
    gap: var(--s3);
    max-width: 720px;
    margin: 8vh auto 0;
  }
  .empty p {
    margin: 0;
  }
  pre {
    margin: 0;
    padding: var(--s3);
    background: var(--surface-2);
    border-radius: var(--r-sm);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    user-select: all;
  }
  .error {
    color: var(--fail);
    display: flex;
    gap: var(--s3);
    align-items: center;
  }
</style>
