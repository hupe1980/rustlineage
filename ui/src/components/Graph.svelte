<!-- The lineage graph: layered left to right, upstream on the left. Every node is a link, so Tab
     walks the graph and Enter opens a node; state is a symbol and a word as well as a colour. -->
<script lang="ts">
  import { layout } from "../lib/layout";
  import { stateLook, tail } from "../lib/format";
  import { href, type Route } from "../lib/route";
  import type { Graph, GraphNode } from "../lib/types";

  type NodeRoute = Extract<Route, { view: "node" }>;
  let { graph, route }: { graph: Graph; route: NodeRoute } = $props();

  const W = 208;
  const H = 46;
  const MAX_CHARS = 26;

  const focusId = $derived(`${route.columns ? "dataset" : route.kind}:${route.namespace}:${route.name}`);
  const byId = $derived(new Map(graph.nodes.map((n) => [n.id, n])));
  const placed = $derived(
    layout(
      graph.nodes.map((n) => n.id),
      graph.edges,
      () => ({ w: W, h: H }),
    ),
  );

  function label(node: GraphNode): string {
    if (node.type === "column") return tail(node.field ?? "", MAX_CHARS);
    if (node.type === "dataset") return tail(node.name, MAX_CHARS);
    return node.name.length > MAX_CHARS ? node.name.slice(0, MAX_CHARS - 1) + "…" : node.name;
  }
  function sub(node: GraphNode): string {
    if (node.type === "column") return tail(node.name, MAX_CHARS + 6);
    return node.namespace.length > MAX_CHARS + 6 ? node.namespace.slice(0, MAX_CHARS + 5) + "…" : node.namespace;
  }
  function link(node: GraphNode): string {
    if (node.type === "column") return href({ ...route, kind: "dataset", namespace: node.namespace, name: node.name, columns: true });
    return href({ ...route, kind: node.type, namespace: node.namespace, name: node.name, columns: false });
  }
  function describe(node: GraphNode): string {
    const what = node.type === "column" ? `column ${node.field} of ${node.namespace}/${node.name}` : `${node.type} ${node.namespace}/${node.name}`;
    return node.type === "job" ? `${what}, ${stateLook(node.state).word}` : what;
  }

  // Pan and zoom: a view box over the laid-out graph.
  let svg = $state<SVGSVGElement | undefined>();
  let width = $state(800);
  let height = $state(500);
  let view = $state({ x: 0, y: 0, k: 1 });
  let fitted = "";

  // Fit the whole graph when it is readable at 70 % or more; otherwise stay readable and centre the
  // node in focus (the controls and the keyboard pan to the rest).
  const MIN_FIT = 0.7;
  function fit(all = false): void {
    const pad = 32;
    const whole = Math.min((width - pad * 2) / Math.max(placed.width, 1), (height - pad * 2) / Math.max(placed.height, 1));
    const k = Math.min(1.25, Math.max(all ? 0.15 : MIN_FIT, whole));
    const focus = placed.boxes.get(focusId) ?? [...placed.boxes.values()].find((b) => b.id.startsWith(`column:${route.namespace}:${route.name}:`));
    if (all || whole >= MIN_FIT || !focus) {
      view = { k, x: (width - placed.width * k) / 2, y: (height - placed.height * k) / 2 };
    } else {
      view = { k, x: width / 2 - (focus.x + focus.w / 2) * k, y: height / 2 - (focus.y + focus.h / 2) * k };
    }
  }
  $effect(() => {
    const key = `${graph.nodes.length}:${graph.edges.length}:${focusId}:${width}x${height}`;
    if (key !== fitted) {
      fitted = key;
      fit();
    }
  });

  function zoom(factor: number, cx = width / 2, cy = height / 2): void {
    const k = Math.min(3, Math.max(0.15, view.k * factor));
    view = { k, x: cx - ((cx - view.x) * k) / view.k, y: cy - ((cy - view.y) * k) / view.k };
  }
  function onwheel(e: WheelEvent): void {
    e.preventDefault();
    if (e.ctrlKey || e.metaKey) {
      const r = svg!.getBoundingClientRect();
      zoom(Math.exp(-e.deltaY / 200), e.clientX - r.left, e.clientY - r.top);
    } else {
      view = { ...view, x: view.x - e.deltaX, y: view.y - e.deltaY };
    }
  }
  let drag: { x: number; y: number; vx: number; vy: number; moved: boolean } | null = null;
  function onpointerdown(e: PointerEvent): void {
    if (e.button !== 0) return;
    drag = { x: e.clientX, y: e.clientY, vx: view.x, vy: view.y, moved: false };
  }
  function onpointermove(e: PointerEvent): void {
    if (!drag) return;
    const dx = e.clientX - drag.x;
    const dy = e.clientY - drag.y;
    if (!drag.moved && Math.hypot(dx, dy) < 4) return;
    if (!drag.moved) svg?.setPointerCapture(e.pointerId);
    drag.moved = true;
    view = { ...view, x: drag.vx + dx, y: drag.vy + dy };
  }
  function onpointerup(): void {
    // A drag that moved is a pan, not a click on the node under it.
    if (drag?.moved) {
      const stop = (ev: Event) => ev.preventDefault();
      svg?.addEventListener("click", stop, { capture: true, once: true });
      setTimeout(() => svg?.removeEventListener("click", stop, { capture: true }), 0);
    }
    drag = null;
  }
  function onkeydown(e: KeyboardEvent): void {
    const step = 60;
    const moves: Record<string, [number, number]> = { ArrowLeft: [step, 0], ArrowRight: [-step, 0], ArrowUp: [0, step], ArrowDown: [0, -step] };
    if (e.key in moves && e.target === svg) {
      e.preventDefault();
      const [dx, dy] = moves[e.key]!;
      view = { ...view, x: view.x + dx, y: view.y + dy };
    } else if (e.key === "+" || e.key === "=") zoom(1.2);
    else if (e.key === "-") zoom(1 / 1.2);
    else if (e.key === "0") fit(true);
  }

  // Hover or keyboard focus lights up a node's own edges.
  let hot = $state<string | null>(null);
  const near = $derived.by(() => {
    const set = new Set<string>();
    if (!hot) return set;
    for (const e of graph.edges) if (e.from === hot || e.to === hot) set.add(e.from).add(e.to);
    return set;
  });

  const DEPTHS = Array.from({ length: 20 }, (_, i) => i + 1);
</script>

<div class="graph">
  <div class="controls glass" role="toolbar" aria-label="Graph">
    <div class="segmented" role="group" aria-label="Direction">
      {#each [["upstream", "Upstream"], ["both", "Both"], ["downstream", "Downstream"]] as [dir, word] (dir)}
        <a class={["seg", { on: route.direction === dir }]} aria-current={route.direction === dir ? "true" : undefined} href={href({ ...route, direction: dir as NodeRoute["direction"] })}>{word}</a>
      {/each}
    </div>
    <label class="depth">
      <span class="muted">Depth</span>
      <select value={route.depth} onchange={(e) => (location.hash = href({ ...route, depth: Number(e.currentTarget.value) }))}>
        {#each DEPTHS as d (d)}
          <option value={d}>{d}</option>
        {/each}
      </select>
    </label>
    {#if route.kind === "dataset"}
      <button class={["seg toggle", { on: route.columns }]} aria-pressed={route.columns} onclick={() => (location.hash = href({ ...route, columns: !route.columns }))}>
        <span aria-hidden="true">⫶</span> Columns
      </button>
    {/if}
    <span class="spacer"></span>
    <button class="btn plain icon" onclick={() => zoom(1 / 1.2)} aria-label="Zoom out" title="Zoom out (−)">−</button>
    <span class="num muted zoom" aria-live="polite">{Math.round(view.k * 100)}%</span>
    <button class="btn plain icon" onclick={() => zoom(1.2)} aria-label="Zoom in" title="Zoom in (+)">+</button>
    <button class="btn plain" onclick={() => fit(true)} title="Show all (0)">Fit</button>
  </div>

  {#if graph.truncated}
    <p class="notice" role="status"><span aria-hidden="true">⚠︎</span> The graph was cut at the server's node limit. Lower the depth or pick one direction.</p>
  {/if}

  <div class="canvas" bind:clientWidth={width} bind:clientHeight={height}>
    {#if graph.nodes.length === 0}
      <p class="empty muted">Nothing linked yet.</p>
    {:else}
      <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions -->
      <svg
        bind:this={svg}
        {width}
        {height}
        role="group"
        aria-label={`Lineage of ${route.namespace}/${route.name}: ${graph.nodes.length} nodes. Arrow keys pan, plus and minus zoom.`}
        tabindex="0"
        {onwheel}
        {onpointerdown}
        {onpointermove}
        {onpointerup}
        onpointercancel={onpointerup}
        {onkeydown}
      >
        <defs>
          <marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
            <path d="M0,0 L8,4 L0,8 z" class="arrow" />
          </marker>
        </defs>
        <g transform={`translate(${view.x},${view.y}) scale(${view.k})`}>
          {#each placed.paths as p (p.from + ">" + p.to)}
            <path d={p.d} class={["edge", { hot: hot && near.has(p.from) && near.has(p.to) && (p.from === hot || p.to === hot) }]} marker-end="url(#arrow)" />
          {/each}
          {#each graph.nodes as node (node.id)}
            {const box = $derived(placed.boxes.get(node.id))}
            {#if box}
              {const look = $derived(stateLook(node.state))}
              <a
                href={link(node)}
                class={["node", node.type, {
                  focus: node.id === focusId || (route.columns && node.type === "column" && node.namespace === route.namespace && node.name === route.name),
                  dim: hot !== null && !near.has(node.id),
                }]}
                aria-label={describe(node)}
                onmouseenter={() => (hot = node.id)}
                onmouseleave={() => (hot = null)}
                onfocus={() => (hot = node.id)}
                onblur={() => (hot = null)}
              >
                <title>{describe(node)}</title>
                <rect x={box.x} y={box.y} width={box.w} height={box.h} rx={node.type === "job" ? 10 : 6} class="box {node.type === 'job' ? look.tone : ''}" />
                {#if node.type === "job"}
                  <rect x={box.x} y={box.y + 8} width="3" height={box.h - 16} rx="1.5" class="bar {look.tone}" />
                  <text x={box.x + box.w - 12} y={box.y + 19} text-anchor="end" class="sym {look.tone}" aria-hidden="true">{look.symbol}</text>
                {/if}
                <text x={box.x + 14} y={box.y + 19} class="name">{label(node)}</text>
                <text x={box.x + 14} y={box.y + 35} class="ns">{node.type === "job" ? `${look.word} · ${sub(node)}` : sub(node)}</text>
              </a>
            {/if}
          {/each}
        </g>
      </svg>
    {/if}
  </div>
</div>

<style>
  .graph {
    position: relative;
    display: flex;
    flex-direction: column;
    height: 100%;
    min-height: 0;
  }
  .controls {
    display: flex;
    align-items: center;
    gap: var(--s2);
    padding: var(--s2) var(--s3);
    border-bottom: 0.5px solid var(--separator);
  }
  .spacer {
    flex: 1;
  }
  .segmented {
    display: inline-flex;
    background: var(--fill);
    border-radius: var(--r-sm);
    padding: 2px;
  }
  .seg {
    padding: 3px 10px;
    border-radius: 5px;
    color: var(--text);
    text-decoration: none;
  }
  .seg.on {
    background: var(--surface);
    box-shadow: 0 0.5px 2px rgba(0, 0, 0, 0.15);
    font-weight: 500;
  }
  .toggle {
    border: 0.5px solid var(--separator);
    background: transparent;
    font: inherit;
    cursor: default;
  }
  .toggle.on {
    background: var(--accent-soft);
    color: var(--accent-ink);
    border-color: transparent;
  }
  .depth {
    display: inline-flex;
    align-items: center;
    gap: var(--s1);
  }
  select {
    font: inherit;
    color: var(--text);
    background: var(--surface);
    border: 0.5px solid var(--separator);
    border-radius: var(--r-sm);
    padding: 2px 4px;
  }
  .icon {
    width: 28px;
    justify-content: center;
    padding: 0;
    font-size: 16px;
  }
  .zoom {
    min-width: 3.2em;
    text-align: center;
  }
  .notice {
    margin: 0;
    padding: var(--s2) var(--s3);
    background: var(--warn-soft);
    color: var(--warn);
  }
  .canvas {
    flex: 1;
    min-height: 0;
    position: relative;
    overflow: hidden;
    background-image: radial-gradient(var(--fill-2) 1px, transparent 1px);
    background-size: 20px 20px;
  }
  svg {
    display: block;
    touch-action: none;
    cursor: grab;
  }
  svg:active {
    cursor: grabbing;
  }
  svg:focus-visible {
    outline-offset: -3px;
  }
  .empty {
    padding: var(--s6);
    text-align: center;
  }
  .edge {
    fill: none;
    stroke: var(--faint);
    stroke-width: 1.5;
    transition: stroke 0.15s var(--ease);
  }
  .edge.hot {
    stroke: var(--accent);
    stroke-width: 2;
  }
  .arrow {
    fill: var(--faint);
  }
  .node {
    cursor: pointer;
    transition: opacity 0.15s var(--ease);
  }
  .node.dim {
    opacity: 0.4;
  }
  .node:focus {
    outline: none;
  }
  .box {
    fill: var(--surface);
    stroke: var(--separator);
    stroke-width: 1;
    filter: drop-shadow(0 1px 1.5px rgba(0, 0, 0, 0.08));
  }
  .dataset .box {
    fill: var(--surface-2);
  }
  .column .box {
    fill: var(--surface);
    stroke-dasharray: 3 2;
  }
  .node:hover .box,
  .node:focus-visible .box {
    stroke: var(--accent);
    stroke-width: 1.5;
  }
  .node:focus-visible .box {
    stroke-width: 3;
    stroke: var(--focus);
  }
  .node.focus .box {
    stroke: var(--accent);
    stroke-width: 2;
  }
  .bar {
    fill: var(--faint);
  }
  .bar.ok {
    fill: var(--ok);
  }
  .bar.fail {
    fill: var(--fail);
  }
  .bar.warn {
    fill: var(--warn);
  }
  .bar.live {
    fill: var(--accent);
  }
  .sym {
    font-size: 12px;
    fill: var(--muted);
  }
  .sym.ok {
    fill: var(--ok);
  }
  .sym.fail {
    fill: var(--fail);
  }
  .sym.warn {
    fill: var(--warn);
  }
  .sym.live {
    fill: var(--accent-ink);
  }
  .name {
    font: 500 13px var(--font);
    fill: var(--text);
  }
  .column .name {
    font: 12px var(--mono);
  }
  .ns {
    font: 11px var(--font);
    fill: var(--muted);
  }
</style>
