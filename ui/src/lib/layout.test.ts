import { describe, expect, it } from "vitest";
import { layout } from "./layout";

const size = () => ({ w: 200, h: 50 });
const overlap = (a: { x: number; y: number; w: number; h: number }, b: typeof a) =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

describe("layout", () => {
  it("puts sources left of what they feed", () => {
    const l = layout(["raw", "load", "clean"], [{ from: "raw", to: "load" }, { from: "load", to: "clean" }], size);
    const [raw, load, clean] = ["raw", "load", "clean"].map((id) => l.boxes.get(id)!);
    expect(raw!.x).toBeLessThan(load!.x);
    expect(load!.x).toBeLessThan(clean!.x);
    expect(l.paths).toHaveLength(2);
  });

  it("moves a source next to its first consumer", () => {
    // a → j1 → b → j2 → c, and d → j2: d sits in j2's previous layer, not at the far left.
    const ids = ["a", "j1", "b", "j2", "c", "d"];
    const edges = [["a", "j1"], ["j1", "b"], ["b", "j2"], ["j2", "c"], ["d", "j2"]].map(([from, to]) => ({ from: from!, to: to! }));
    const l = layout(ids, edges, size);
    expect(l.boxes.get("d")!.layer).toBe(l.boxes.get("j2")!.layer - 1);
  });

  it("lays out a cycle without overlaps", () => {
    const l = layout(["job", "table"], [{ from: "job", to: "table" }, { from: "table", to: "job" }], size);
    const [a, b] = [l.boxes.get("job")!, l.boxes.get("table")!];
    expect(overlap(a, b)).toBe(false);
    expect(l.paths).toHaveLength(2);
  });

  it("never overlaps boxes and orders to avoid crossings", () => {
    // Two parallel chains: x1 → x2 and y1 → y2 must not cross.
    const l = layout(["x1", "y1", "y2", "x2"], [{ from: "x1", to: "x2" }, { from: "y1", to: "y2" }], size);
    const above = (a: string, b: string) => l.boxes.get(a)!.y < l.boxes.get(b)!.y;
    expect(above("x1", "y1")).toBe(above("x2", "y2"));
    const boxes = [...l.boxes.values()];
    for (const a of boxes) for (const b of boxes) if (a !== b) expect(overlap(a, b)).toBe(false);
  });

  it("lays out 200 nodes in well under 200 ms", () => {
    // A fan-in/fan-out pipeline: 10 layers of 20 nodes, each fed by two of the previous layer.
    const ids: string[] = [];
    const edges: { from: string; to: string }[] = [];
    for (let l = 0; l < 10; l++) {
      for (let i = 0; i < 20; i++) {
        ids.push(`${l}:${i}`);
        if (l > 0) {
          edges.push({ from: `${l - 1}:${i}`, to: `${l}:${i}` });
          edges.push({ from: `${l - 1}:${(i * 7) % 20}`, to: `${l}:${i}` });
        }
      }
    }
    const started = performance.now();
    const l = layout(ids, edges, size);
    const took = performance.now() - started;
    expect(l.boxes.size).toBe(200);
    expect(took).toBeLessThan(100);
  });
});
