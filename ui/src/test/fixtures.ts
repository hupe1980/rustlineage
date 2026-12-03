// The API, stubbed: a small pipeline whose names and facets carry markup and a `javascript:` URL,
// so every test also proves they stay text.
import { flushSync, mount, unmount } from "svelte";
import { vi } from "vitest";
import App from "../App.svelte";

export const XSS = `<img src=x onerror="globalThis.pwned=1">`;
const t = (min: number) => new Date(Date.now() - min * 60_000).toISOString();
const ref = (namespace: string, name: string) => ({ namespace, name });
const run = (id: string, state: string, started: number, ended: number | null) => ({
  id, state, started: t(started), ended: ended === null ? null : t(ended), updated: t(ended ?? started),
});

export const runs = Array.from({ length: 40 }, (_, i) =>
  run(`0190000${String(i).padStart(2, "0")}-0000-7000-8000-000000000000`, i === 0 ? "FAIL" : "COMPLETE", 60 + i * 1440, 55 + i * 1440),
);
const job = {
  namespace: "shop", name: `load ${XSS}`,
  inputs: [ref("s3://lake", "raw/orders")], outputs: [ref("s3://lake", `marts/${XSS}`)],
  latestRun: runs[0], updated: t(55),
  facets: {
    documentation: { description: `Docs ${XSS}` },
    sql: { query: Array.from({ length: 60 }, (_, i) => `SELECT ${i} -- ${XSS}`).join("\n") },
    sourceCodeLocation: { type: "git", url: "javascript:globalThis.pwned=1", path: "jobs/load.py" },
    acme: { blob: "x".repeat(1_000_000), html: XSS },
  },
  runs,
};
const dataset = {
  namespace: "s3://lake", name: "raw/orders", producers: [ref("shop", job.name)], consumers: [], updated: t(60),
  facets: { schema: { fields: [{ name: "id", type: "BIGINT", description: XSS }] } },
  columns: { id: [{ namespace: "postgres://db:5432", name: "app.orders", field: "id" }] },
};
const events = Array.from({ length: 1000 }, (_, i) => ({
  seq: i + 1, eventType: i === 999 ? "FAIL" : "RUNNING", eventTime: t(60 - i / 20), event: { note: XSS, i },
}));
export const fixtures: Record<string, unknown> = {
  "/namespaces": { namespaces: [{ name: "shop", jobs: 1, datasets: 0 }, { name: "s3://lake", jobs: 0, datasets: 1 }] },
  "/namespaces/shop/jobs": { items: [job], total: 1, offset: 0, limit: 200 },
  "/namespaces/s3%3A%2F%2Flake/datasets": { items: [dataset], total: 1, offset: 0, limit: 200 },
  [`/namespaces/shop/jobs/${encodeURIComponent(job.name)}`]: job,
  "/namespaces/s3%3A%2F%2Flake/datasets/raw%2Forders": dataset,
  "/lineage": {
    nodes: [
      { id: "dataset:s3://lake:raw/orders", type: "dataset", namespace: "s3://lake", name: "raw/orders" },
      { id: `job:shop:${job.name}`, type: "job", namespace: "shop", name: job.name, state: "FAIL" },
      { id: `dataset:s3://lake:marts/${XSS}`, type: "dataset", namespace: "s3://lake", name: `marts/${XSS}` },
    ],
    edges: [
      { from: "dataset:s3://lake:raw/orders", to: `job:shop:${job.name}` },
      { from: `job:shop:${job.name}`, to: `dataset:s3://lake:marts/${XSS}` },
    ],
    truncated: true,
  },
  [`/runs/${runs[0]!.id}`]: {
    ...runs[0], job: ref("shop", job.name), parent: null, inputs: job.inputs, outputs: [],
    facets: { errorMessage: { message: `boom ${XSS}`, programmingLanguage: "SQL", stackTrace: `at ${XSS}` } },
    events,
  },
  "/search": { hits: [{ type: "job", namespace: "shop", name: job.name, state: "FAIL", updated: t(55) }] },
};
export const jobHash = `#/job/shop/${encodeURIComponent(job.name)}`;
export const datasetHash = `#/dataset/${encodeURIComponent("s3://lake")}/${encodeURIComponent("raw/orders")}`;
export const runHash = `#/run/${runs[0]!.id}`;

export type Call = { url: string; headers: Record<string, string> };
export const calls: Call[] = [];

/** Stub fetch: the fixtures, a stream that stays open, and `status` for a path to fail with. */
export function stubApi(status: (path: string, headers: Record<string, string>) => number = () => 200): void {
  calls.length = 0;
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit = {}) => {
      const headers = (init.headers ?? {}) as Record<string, string>;
      calls.push({ url, headers });
      const path = url.replace(/^\.\.\/api\/v1/, "").split("?")[0]!;
      if (path === "/stream") return new Response(new ReadableStream({ start() {} }), { status: status(path, headers), headers: { "content-type": "text/event-stream" } });
      const code = status(path, headers);
      const body = code === 200 ? fixtures[path] : { error: "unauthorized" };
      return new Response(JSON.stringify(body ?? { error: `no ${path}` }), { status: body ? code : 404, headers: { "content-type": "application/json" } });
    }),
  );
}

let app: ReturnType<typeof mount> | null = null;

export async function settle(rounds = 10): Promise<void> {
  for (let i = 0; i < rounds; i++) {
    await new Promise((r) => setTimeout(r, 5));
    flushSync();
  }
}

export async function at(hash: string): Promise<HTMLElement> {
  location.hash = hash;
  const target = document.createElement("div");
  document.body.append(target);
  app = mount(App, { target });
  await settle();
  return target;
}

export function teardown(): void {
  if (app) unmount(app);
  app = null;
  document.body.innerHTML = "";
  sessionStorage.clear();
  localStorage.clear();
  vi.unstubAllGlobals();
}
