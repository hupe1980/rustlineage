<!-- The live strip: whether the stream is connected, and the latest events, newest first. -->
<script lang="ts">
  import { live } from "../lib/live.svelte";
  import { stateLook, time, short } from "../lib/format";
  import { href, nodeHref } from "../lib/route";

  let open = $state(false);
  const latest = $derived(live.items[0]);
  const status = $derived(
    live.status === "live" ? { tone: "live", word: "Live" } : live.status === "connecting" ? { tone: "none", word: "Connecting…" } : { tone: "fail", word: "Offline, retrying" },
  );
  const link = (i: (typeof live.items)[number]) =>
    i.kind === "run" && i.runId ? href({ view: "run", id: i.runId }) : nodeHref(i.kind === "dataset" ? "dataset" : "job", i.namespace, i.name);
</script>

<aside class="live glass" aria-label="Live events">
  {#if open && live.items.length}
    <ol class="list">
      {#each live.items as item (item.seq)}
        {const look = $derived(stateLook(item.state))}
        <li>
          <a href={link(item)}>
            <span class="num muted t">{time(item.time)}</span>
            {#if item.kind === "run"}<span class="state {look.tone}"><span aria-hidden="true">{look.symbol}</span>{look.word}</span>{:else}<span class="state none">{item.kind}</span>{/if}
            <span class="what">{item.kind === "dataset" ? short(item.name) : item.name}</span>
            <span class="muted ns">{item.namespace}</span>
          </a>
        </li>
      {/each}
    </ol>
  {/if}
  <div class="bar">
    <span class="dot {status.tone}" aria-hidden="true"></span>
    <span role="status">{status.word}{live.missed ? ` · missed ${live.missed}` : ""}</span>
    {#if latest}
      <span class="sep" aria-hidden="true">·</span>
      <span class="muted latest">Last: {latest.kind === "run" ? stateLook(latest.state).word.toLowerCase() : latest.kind} {latest.name} at {time(latest.time)}</span>
    {/if}
    <span class="spacer"></span>
    {#if live.items.length}
      <button class="btn plain" aria-expanded={open} onclick={() => (open = !open)}>{open ? "Hide" : `Recent ${live.items.length}`}</button>
    {/if}
  </div>
</aside>

<style>
  .live {
    border-top: 0.5px solid var(--separator);
    font-size: 12px;
  }
  .bar {
    display: flex;
    align-items: center;
    gap: var(--s2);
    height: 30px;
    padding: 0 var(--s3);
  }
  .spacer {
    flex: 1;
  }
  .latest {
    overflow: hidden;
    white-space: nowrap;
    text-overflow: ellipsis;
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--faint);
  }
  .dot.live {
    background: var(--ok);
    box-shadow: 0 0 0 3px var(--ok-soft);
    animation: pulse 2s ease-in-out infinite;
  }
  .dot.fail {
    background: var(--fail);
  }
  @keyframes pulse {
    50% {
      box-shadow: 0 0 0 5px transparent;
    }
  }
  .list {
    list-style: none;
    margin: 0;
    padding: var(--s1);
    max-height: 240px;
    overflow: auto;
    border-bottom: 0.5px solid var(--separator);
  }
  .list a {
    display: flex;
    align-items: center;
    gap: var(--s3);
    padding: 4px var(--s2);
    border-radius: var(--r-sm);
    color: var(--text);
    text-decoration: none;
  }
  .list a:hover {
    background: var(--fill);
  }
  .t {
    width: 6em;
  }
  .what {
    font-weight: 500;
  }
  .ns {
    overflow: hidden;
    white-space: nowrap;
    text-overflow: ellipsis;
  }
</style>
