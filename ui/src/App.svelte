<script lang="ts">
  import { onTokenNeeded } from "./lib/api";
  import { follow } from "./lib/sse";
  import { live, push, summarise } from "./lib/live.svelte";
  import { parseRoute } from "./lib/route";
  import Overview from "./views/Overview.svelte";
  import Node from "./views/Node.svelte";
  import Run from "./views/Run.svelte";
  import Search from "./components/Search.svelte";
  import TokenSheet from "./components/TokenSheet.svelte";
  import Live from "./components/Live.svelte";

  let route = $state(parseRoute(location.hash));
  let searching = $state(false);
  let asking: ((token: string | null) => void) | null = $state(null);

  // One prompt at a time, however many requests got a 401.
  let pending: Promise<string | null> | null = null;
  onTokenNeeded(() => (pending ??= new Promise<string | null>((resolve) => (asking = resolve)).finally(() => (pending = null))));

  $effect(() => {
    const onhash = () => {
      route = parseRoute(location.hash);
      document.getElementById("main")?.focus({ preventScroll: true });
    };
    addEventListener("hashchange", onhash);
    const stream = follow(
      (e) => {
        const item = summarise(e.seq, e.data);
        if (item) push(item);
      },
      (status, missed) => {
        live.status = status;
        if (missed) live.missed += missed;
      },
    );
    return () => {
      removeEventListener("hashchange", onhash);
      stream.close();
    };
  });

  function onkeydown(e: KeyboardEvent): void {
    const typing = e.target instanceof HTMLElement && (e.target.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(e.target.tagName));
    if ((e.key === "/" && !typing && !e.metaKey && !e.ctrlKey) || (e.key === "k" && (e.metaKey || e.ctrlKey))) {
      e.preventDefault();
      searching = true;
    }
  }

  const THEMES = ["system", "light", "dark"] as const;
  let theme = $state<(typeof THEMES)[number]>((localStorage.getItem("rustlineage.theme") as (typeof THEMES)[number]) ?? "system");
  $effect(() => {
    if (theme === "system") {
      delete document.documentElement.dataset.theme;
      localStorage.removeItem("rustlineage.theme");
    } else {
      document.documentElement.dataset.theme = theme;
      localStorage.setItem("rustlineage.theme", theme);
    }
  });

  const title = $derived(
    route.view === "overview" ? "Overview" : route.view === "run" ? "Run" : route.name,
  );
  $effect(() => {
    document.title = route.view === "overview" ? "rustlineage" : `${title} · rustlineage`;
  });
</script>

<svelte:window {onkeydown} />

<a class="skip" href="#main" onclick={(e) => { e.preventDefault(); document.getElementById("main")?.focus(); }}>Skip to content</a>
<div class="shell">
  <header class="toolbar glass">
    <a class="brand" href="#/" aria-label="rustlineage overview">
      <img src="./favicon.svg" alt="" width="20" height="20" />
      <span>rustlineage</span>
    </a>
    <nav aria-label="Breadcrumb" class="crumbs">
      {#if route.view !== "overview"}
        <span aria-hidden="true" class="muted">›</span>
        {#if route.view === "node"}<span class="muted">{route.namespace}</span><span aria-hidden="true" class="muted">›</span>{/if}
        <span aria-current="page" class="here">{title}</span>
      {/if}
    </nav>
    <span class="spacer"></span>
    <button class="search" onclick={() => (searching = true)} aria-keyshortcuts="/ Meta+K">
      <span aria-hidden="true">⌕</span> Search <kbd aria-hidden="true">/</kbd>
    </button>
    <button
      class="btn plain theme"
      onclick={() => (theme = THEMES[(THEMES.indexOf(theme) + 1) % THEMES.length]!)}
      aria-label={`Appearance: ${theme}`}
      title={`Appearance: ${theme}`}
    >
      <span aria-hidden="true">{theme === "light" ? "☀︎" : theme === "dark" ? "☾" : "◐"}</span>
    </button>
  </header>

  <main id="main" tabindex="-1">
    {#if route.view === "overview"}
      <div class="scroll"><Overview /></div>
    {:else if route.view === "node"}
      {#key `${route.kind}:${route.namespace}:${route.name}`}
        <Node {route} />
      {/key}
    {:else}
      {#key route.id}
        <div class="scroll"><Run id={route.id} /></div>
      {/key}
    {/if}
  </main>

  <Live />
</div>

<Search bind:open={searching} />
<TokenSheet bind:asking />

<style>
  .shell {
    display: grid;
    grid-template-rows: auto minmax(0, 1fr) auto;
    height: 100%;
  }
  .toolbar {
    display: flex;
    align-items: center;
    gap: var(--s3);
    height: 48px;
    padding: 0 var(--s4);
    border-bottom: 0.5px solid var(--separator);
    position: relative;
    z-index: 2;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: var(--s2);
    color: var(--text);
    text-decoration: none;
    font: 600 14px var(--display);
  }
  .crumbs {
    display: flex;
    align-items: center;
    gap: var(--s2);
    min-width: 0;
    overflow: hidden;
    white-space: nowrap;
  }
  .crumbs .muted {
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .here {
    font-weight: 500;
  }
  .spacer {
    flex: 1;
  }
  .search {
    display: inline-flex;
    align-items: center;
    gap: var(--s2);
    width: 220px;
    height: 28px;
    padding: 0 var(--s2);
    border-radius: var(--r-sm);
    border: 0;
    background: var(--fill);
    color: var(--muted);
    cursor: default;
  }
  .search kbd {
    margin-left: auto;
    font: 11px var(--font);
    border: 0.5px solid var(--separator);
    border-radius: 4px;
    padding: 0 5px;
  }
  @media (max-width: 640px) {
    .search {
      width: auto;
    }
    .search kbd,
    .crumbs {
      display: none;
    }
  }
  .theme {
    width: 28px;
    padding: 0;
    justify-content: center;
    color: var(--muted);
  }
  main {
    min-height: 0;
    outline: none;
  }
  .scroll {
    height: 100%;
    overflow: auto;
  }
  .skip {
    position: absolute;
    left: -9999px;
  }
  .skip:focus {
    left: var(--s2);
    top: var(--s2);
    z-index: 10;
    padding: var(--s2) var(--s3);
    background: var(--surface);
    border-radius: var(--r-sm);
  }
</style>
