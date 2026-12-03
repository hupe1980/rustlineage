// A layered (Sugiyama-style) layout for lineage graphs: sources on the left, consumers on the right.
//
// 1. Cycles (a job that reads what it writes) are broken by reversing DFS back edges, for layering only.
// 2. Longest-path layering from the sources; a source then moves right to sit just before its first
//    consumer, so inputs are not stranded at the far left.
// 3. Barycentre sweeps (down, up, ×4) order each layer to reduce crossings.
// 4. Fixed boxes on a grid; edges are cubic Béziers from right edge to left edge.
// Graphs are bounded by the server's node cap (1,000), so the plain O(V·E) passes are enough.

export interface Box { id: string; x: number; y: number; w: number; h: number; layer: number }
export interface Path { from: string; to: string; d: string }
export interface Layout { boxes: Map<string, Box>; paths: Path[]; width: number; height: number }

export interface Size { w: number; h: number }
const GAP_X = 72;
const GAP_Y = 20;

export function layout(ids: string[], edges: { from: string; to: string }[], size: (id: string) => Size): Layout {
  const known = new Set(ids);
  const links = edges.filter((e) => known.has(e.from) && known.has(e.to) && e.from !== e.to);
  const out = new Map(ids.map((id) => [id, [] as string[]]));
  for (const e of links) out.get(e.from)!.push(e.to);

  // 1. Back edges, found by an iterative DFS in node order.
  const back = new Set<string>();
  const state = new Map<string, 1 | 2>();
  for (const root of ids) {
    if (state.has(root)) continue;
    const stack: [string, number][] = [[root, 0]];
    state.set(root, 1);
    while (stack.length) {
      const top = stack[stack.length - 1]!;
      const next = out.get(top[0])![top[1]++];
      if (next === undefined) {
        state.set(top[0], 2);
        stack.pop();
      } else if (state.get(next) === 1) back.add(`${top[0]}\u0000${next}`);
      else if (!state.has(next)) {
        state.set(next, 1);
        stack.push([next, 0]);
      }
    }
  }
  const dag = links.map((e) => (back.has(`${e.from}\u0000${e.to}`) ? { from: e.to, to: e.from } : e));
  const preds = new Map(ids.map((id) => [id, [] as string[]]));
  const succs = new Map(ids.map((id) => [id, [] as string[]]));
  for (const e of dag) {
    preds.get(e.to)!.push(e.from);
    succs.get(e.from)!.push(e.to);
  }

  // 2. Longest path from the sources, in topological order (Kahn).
  const indegree = new Map(ids.map((id) => [id, preds.get(id)!.length]));
  const order: string[] = ids.filter((id) => indegree.get(id) === 0);
  for (let i = 0; i < order.length; i++) {
    for (const s of succs.get(order[i]!)!) {
      indegree.set(s, indegree.get(s)! - 1);
      if (indegree.get(s) === 0) order.push(s);
    }
  }
  const layer = new Map<string, number>();
  for (const id of order) layer.set(id, Math.max(0, ...preds.get(id)!.map((p) => layer.get(p)! + 1)));
  for (const id of [...order].reverse()) {
    if (preds.get(id)!.length === 0 && succs.get(id)!.length) {
      layer.set(id, Math.min(...succs.get(id)!.map((s) => layer.get(s)!)) - 1);
    }
  }

  // 3. Order within layers by barycentre of the neighbours already placed.
  const count = Math.max(0, ...layer.values()) + 1;
  const layers: string[][] = Array.from({ length: count }, () => []);
  for (const id of ids) layers[layer.get(id)!]!.push(id);
  const pos = new Map<string, number>();
  const place = () => layers.forEach((l) => l.forEach((id, i) => pos.set(id, i)));
  place();
  const sweep = (range: number[], neighbours: Map<string, string[]>) => {
    for (const i of range) {
      const centre = (id: string) => {
        const ns = neighbours.get(id)!;
        return ns.length ? ns.reduce((s, n) => s + pos.get(n)!, 0) / ns.length : pos.get(id)!;
      };
      const keyed = layers[i]!.map((id) => [centre(id), pos.get(id)!, id] as const);
      keyed.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
      layers[i] = keyed.map((k) => k[2]);
      layers[i]!.forEach((id, j) => pos.set(id, j));
    }
  };
  const down = Array.from({ length: count }, (_, i) => i).slice(1);
  const up = Array.from({ length: count }, (_, i) => count - 1 - i).slice(1);
  for (let round = 0; round < 4; round++) {
    sweep(down, preds);
    sweep(up, succs);
  }

  // 4. Coordinates: columns as wide as their widest box, layers centred vertically.
  const widths = layers.map((l) => Math.max(0, ...l.map((id) => size(id).w)));
  const heights = layers.map((l) => l.reduce((s, id) => s + size(id).h, 0) + GAP_Y * Math.max(0, l.length - 1));
  const height = Math.max(0, ...heights);
  const boxes = new Map<string, Box>();
  let x = 0;
  layers.forEach((l, i) => {
    let y = (height - heights[i]!) / 2;
    for (const id of l) {
      const { w, h } = size(id);
      boxes.set(id, { id, x: x + (widths[i]! - w) / 2, y, w, h, layer: i });
      y += h + GAP_Y;
    }
    x += widths[i]! + GAP_X;
  });
  const width = Math.max(0, x - GAP_X);

  const paths = links.map((e) => {
    const a = boxes.get(e.from)!;
    const b = boxes.get(e.to)!;
    const x1 = a.x + a.w;
    const y1 = a.y + a.h / 2;
    const x2 = b.x;
    const y2 = b.y + b.h / 2;
    const bend = Math.max(40, Math.abs(x2 - x1) / 2);
    return { from: e.from, to: e.to, d: `M${x1},${y1} C${x1 + bend},${y1} ${x2 - bend},${y2} ${x2},${y2}` };
  });
  return { boxes, paths, width, height };
}
