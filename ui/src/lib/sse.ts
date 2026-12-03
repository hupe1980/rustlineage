// The live stream over fetch (EventSource cannot send the token), resuming after the last id it saw.

import { BASE, headers } from "./api";

export interface LiveEvent { seq: number; data: string }
export type LiveStatus = "connecting" | "live" | "offline";

export interface Subscription { close(): void }

/** Parse complete server-sent-event blocks off the front of `buffer`. */
export function parse(buffer: string): { events: { id?: string; event: string; data: string }[]; rest: string } {
  const events: { id?: string; event: string; data: string }[] = [];
  const text = buffer.replace(/\r\n/g, "\n");
  let start = 0;
  for (let end = text.indexOf("\n\n"); end !== -1; end = text.indexOf("\n\n", start)) {
    const block = text.slice(start, end);
    start = end + 2;
    let id: string | undefined;
    let event = "message";
    const data: string[] = [];
    for (const line of block.split("\n")) {
      if (line.startsWith(":")) continue;
      const colon = line.indexOf(":");
      const field = colon === -1 ? line : line.slice(0, colon);
      const value = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
      if (field === "id") id = value;
      else if (field === "event") event = value;
      else if (field === "data") data.push(value);
    }
    if (data.length) events.push({ id, event, data: data.join("\n") });
  }
  return { events, rest: text.slice(start) };
}

export function follow(
  onEvent: (e: LiveEvent) => void,
  onStatus: (s: LiveStatus, missed?: number) => void,
): Subscription {
  let closed = false;
  let last: number | null = null;
  let wait = 1000;
  const controller = new AbortController();

  async function connect(): Promise<void> {
    while (!closed) {
      onStatus("connecting");
      try {
        const url = last === null ? `${BASE}/stream` : `${BASE}/stream?after=${last}`;
        const response = await fetch(url, { headers: { accept: "text/event-stream", ...headers() }, signal: controller.signal });
        if (!response.ok || !response.body) throw new Error(String(response.status));
        onStatus("live");
        wait = 1000;
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let buffer = "";
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          const parsed = parse(buffer + value);
          buffer = parsed.rest;
          for (const e of parsed.events) {
            if (e.event === "lagged") onStatus("live", Number(e.data));
            else if (e.event === "lineage" && e.id) {
              last = Number(e.id);
              onEvent({ seq: last, data: e.data });
            }
          }
        }
      } catch {
        if (closed) return;
      }
      if (closed) return;
      onStatus("offline");
      await new Promise((r) => setTimeout(r, wait));
      wait = Math.min(wait * 2, 10_000);
    }
  }
  void connect();
  return {
    close() {
      closed = true;
      controller.abort();
    },
  };
}
