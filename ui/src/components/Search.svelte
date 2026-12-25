<!-- The search palette: `/` or ⌘K anywhere, type, arrows, Enter. -->
<script lang="ts">
  import { get } from "../lib/api";
  import { ago, short } from "../lib/format";
  import { nodeHref } from "../lib/route";
  import StateChip from "./StateChip.svelte";
  import type { SearchHit } from "../lib/types";

  let { open = $bindable(false) }: { open?: boolean } = $props();
  const HITS = 20;

  let q = $state("");
  let hits = $state<SearchHit[]>([]);
  let active = $state(0);
  let failed = $state<string | null>(null);
  let input = $state<HTMLInputElement | undefined>();
  let dialog = $state<HTMLDialogElement | undefined>();
  let ticket = 0;

  $effect(() => {
    if (open && dialog && !dialog.open) {
      dialog.showModal();
      input?.select();
    } else if (!open && dialog?.open) dialog.close();
  });

  $effect(() => {
    const query = q.trim();
    const mine = ++ticket;
    if (!query) {
      hits = [];
      failed = null;
      return;
    }
    const timer = setTimeout(async () => {
      try {
        const found = await get<{ hits: SearchHit[] }>(`/search?q=${encodeURIComponent(query)}&limit=${HITS}`);
        if (mine === ticket) {
          hits = found.hits.slice(0, HITS);
          active = 0;
          failed = null;
        }
      } catch (e) {
        if (mine === ticket) failed = e instanceof Error ? e.message : String(e);
      }
    }, 120);
    return () => clearTimeout(timer);
  });

  function go(hit: SearchHit | undefined): void {
    if (!hit) return;
    location.hash = nodeHref(hit.type, hit.namespace, hit.name);
    open = false;
  }
  function onkeydown(e: KeyboardEvent): void {
    if (e.key === "ArrowDown") {
      e.preventDefault();
      active = Math.min(active + 1, hits.length - 1);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      active = Math.max(active - 1, 0);
    } else if (e.key === "Enter") {
      e.preventDefault();
      go(hits[active]);
    }
  }
</script>

<dialog bind:this={dialog} class="palette glass" aria-label="Search" onclose={() => (open = false)} onclick={(e) => e.target === dialog && (open = false)}>
  <div class="field">
    <span aria-hidden="true" class="glyph">⌕</span>
    <input
      bind:this={input}
      bind:value={q}
      {onkeydown}
      type="search"
      placeholder="Jobs and datasets"
      aria-label="Search jobs and datasets"
      role="combobox"
      aria-expanded={hits.length > 0}
      aria-controls="search-hits"
      aria-activedescendant={hits.length ? `hit-${active}` : undefined}
      autocomplete="off"
      spellcheck="false"
    />
    <kbd>esc</kbd>
  </div>
  {#if failed}
    <p class="message fail" role="alert">{failed}</p>
  {:else if q.trim() && hits.length === 0}
    <p class="message muted" role="status">Nothing matches “{q.trim()}”.</p>
  {/if}
  <ul id="search-hits" role="listbox" aria-label="Results">
    {#each hits as hit, i (hit.type + hit.namespace + "\u0000" + hit.name)}
      <li id={`hit-${i}`} role="option" aria-selected={i === active} class={{ active: i === active }} onmousemove={() => (active = i)} onclick={() => go(hit)} onkeydown={() => {}}>
        <span class="kind" aria-hidden="true">{hit.type === "job" ? "⚙︎" : "▤"}</span>
        <span class="text">
          <span class="name">{hit.type === "dataset" ? short(hit.name) : hit.name}</span>
          <span class="ns muted">{hit.type} · {hit.namespace}{hit.type === "dataset" && short(hit.name) !== hit.name ? ` / ${hit.name}` : ""}</span>
        </span>
        {#if hit.type === "job"}<StateChip state={hit.state} compact />{/if}
        <span class="when muted">{ago(hit.updated)}</span>
      </li>
    {/each}
  </ul>
</dialog>

<style>
  .palette {
    width: min(640px, calc(100vw - 32px));
    margin: 12vh auto auto;
    padding: 0;
    border: 0.5px solid var(--separator);
    border-radius: var(--r-xl);
    box-shadow: var(--shadow-sheet);
    color: var(--text);
  }
  .palette::backdrop {
    background: rgba(0, 0, 0, 0.18);
  }
  .field {
    display: flex;
    align-items: center;
    gap: var(--s2);
    padding: var(--s3) var(--s4);
    border-bottom: 0.5px solid var(--separator);
  }
  .glyph {
    font-size: 18px;
    color: var(--muted);
  }
  input {
    flex: 1;
    border: 0 !important;
    background: transparent !important;
    font-size: 17px !important;
    outline: none;
  }
  input::-webkit-search-cancel-button {
    display: none;
  }
  kbd {
    font: 11px var(--font);
    color: var(--muted);
    border: 0.5px solid var(--separator);
    border-radius: 4px;
    padding: 1px 5px;
  }
  .message {
    margin: 0;
    padding: var(--s3) var(--s4);
  }
  .fail {
    color: var(--fail);
  }
  ul {
    list-style: none;
    margin: 0;
    padding: var(--s1);
    max-height: 50vh;
    overflow: auto;
  }
  ul:empty {
    display: none;
  }
  li {
    display: flex;
    align-items: center;
    gap: var(--s3);
    padding: 7px var(--s3);
    border-radius: var(--r);
    cursor: default;
  }
  li.active {
    background: var(--accent);
    color: #fff;
  }
  li.active .muted {
    color: rgba(255, 255, 255, 0.85);
  }
  .text {
    flex: 1;
    display: grid;
    min-width: 0;
  }
  .name {
    font-weight: 500;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .ns {
    font-size: 11px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .kind {
    width: 18px;
    text-align: center;
  }
  .when {
    font-size: 11px;
    white-space: nowrap;
  }
</style>
