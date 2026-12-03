// Hash routes: every view has an address that can be shared, and Back works.

import type { Kind } from "./types";

export type Direction = "upstream" | "downstream" | "both";
export type Route =
  | { view: "overview" }
  | { view: "node"; kind: Kind; namespace: string; name: string; direction: Direction; depth: number; columns: boolean }
  | { view: "run"; id: string };

const DIRECTIONS: Direction[] = ["upstream", "downstream", "both"];

export function parseRoute(hash: string): Route {
  const [path = "", query = ""] = hash.replace(/^#/, "").split("?");
  const parts = path.split("/").filter(Boolean).map((p) => {
    try {
      return decodeURIComponent(p);
    } catch {
      return p;
    }
  });
  const params = new URLSearchParams(query);
  if ((parts[0] === "job" || parts[0] === "dataset") && parts.length === 3) {
    const direction = params.get("dir") as Direction;
    const depth = Number(params.get("depth") ?? 2);
    return {
      view: "node",
      kind: parts[0],
      namespace: parts[1]!,
      name: parts[2]!,
      direction: DIRECTIONS.includes(direction) ? direction : "both",
      depth: Number.isInteger(depth) && depth >= 1 && depth <= 20 ? depth : 2,
      columns: parts[0] === "dataset" && params.get("columns") === "1",
    };
  }
  if (parts[0] === "run" && parts[1]) return { view: "run", id: parts[1] };
  return { view: "overview" };
}

export function href(route: Route): string {
  switch (route.view) {
    case "overview":
      return "#/";
    case "run":
      return `#/run/${encodeURIComponent(route.id)}`;
    case "node": {
      const params = new URLSearchParams();
      if (route.direction !== "both") params.set("dir", route.direction);
      if (route.depth !== 2) params.set("depth", String(route.depth));
      if (route.columns) params.set("columns", "1");
      const q = params.toString();
      return `#/${route.kind}/${encodeURIComponent(route.namespace)}/${encodeURIComponent(route.name)}${q ? `?${q}` : ""}`;
    }
  }
}

export const nodeHref = (kind: Kind, namespace: string, name: string) =>
  href({ view: "node", kind, namespace, name, direction: "both", depth: 2, columns: false });
