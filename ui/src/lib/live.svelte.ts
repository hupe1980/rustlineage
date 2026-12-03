// The live stream, shared: the strip shows it, open views refresh on it.

import type { State } from "./types";

export interface LiveItem {
  seq: number;
  time: string;
  state?: State;
  kind: "run" | "job" | "dataset";
  namespace: string;
  name: string;
  runId?: string;
  touches: string[];
}

export const live = $state({ items: [] as LiveItem[], status: "connecting" as "connecting" | "live" | "offline", missed: 0, version: 0 });

const CAP = 50;

/** One stream event, read defensively: it is whatever a producer sent. */
export function summarise(seq: number, data: string): LiveItem | null {
  let e: Record<string, any>;
  try {
    e = JSON.parse(data);
  } catch {
    return null;
  }
  if (!e || typeof e !== "object") return null;
  const str = (v: unknown) => (typeof v === "string" ? v : "");
  const refs = (list: unknown) =>
    Array.isArray(list) ? list.map((d) => `dataset:${str(d?.namespace)}:${str(d?.name)}`) : [];
  if (e.dataset) {
    const ns = str(e.dataset.namespace);
    const name = str(e.dataset.name);
    return { seq, time: str(e.eventTime), kind: "dataset", namespace: ns, name, touches: [`dataset:${ns}:${name}`] };
  }
  const ns = str(e.job?.namespace);
  const name = str(e.job?.name);
  const touches = [`job:${ns}:${name}`, ...refs(e.inputs), ...refs(e.outputs)];
  if (e.run || e.eventType) {
    return { seq, time: str(e.eventTime), kind: "run", state: str(e.eventType) as State, namespace: ns, name, runId: str(e.run?.runId), touches };
  }
  return { seq, time: str(e.eventTime), kind: "job", namespace: ns, name, touches };
}

export function push(item: LiveItem): void {
  live.items = [item, ...live.items].slice(0, CAP);
  live.version++;
}
