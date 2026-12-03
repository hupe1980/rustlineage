import type { State } from "./types";

/** How a state reads: a class for its colour, a symbol and a word — never colour alone. */
export function stateLook(state: State | undefined | null): { tone: string; symbol: string; word: string } {
  switch (state) {
    case "COMPLETE":
      return { tone: "ok", symbol: "✓", word: "Complete" };
    case "FAIL":
      return { tone: "fail", symbol: "✕", word: "Failed" };
    case "ABORT":
      return { tone: "warn", symbol: "■", word: "Aborted" };
    case "START":
      return { tone: "live", symbol: "▶", word: "Started" };
    case "RUNNING":
      return { tone: "live", symbol: "◐", word: "Running" };
    case "OTHER":
      return { tone: "none", symbol: "•", word: "Other" };
    default:
      return { tone: "none", symbol: "–", word: "No runs" };
  }
}

const units: [Intl.RelativeTimeFormatUnit, number][] = [
  ["year", 31_536_000], ["month", 2_592_000], ["week", 604_800], ["day", 86_400], ["hour", 3_600], ["minute", 60], ["second", 1],
];
const relative = new Intl.RelativeTimeFormat(undefined, { numeric: "auto" });

/** "3 minutes ago". */
export function ago(iso: string | null | undefined, now = Date.now()): string {
  if (!iso) return "—";
  const seconds = Math.round((Date.parse(iso) - now) / 1000);
  for (const [unit, size] of units) {
    if (Math.abs(seconds) >= size || unit === "second") return relative.format(Math.round(seconds / size), unit);
  }
  return "";
}

/** "4 min 12 s", "1 h 05 min", or "—". */
export function duration(from: string | null | undefined, to: string | null | undefined): string {
  if (!from || !to) return "—";
  const s = Math.max(0, Math.round((Date.parse(to) - Date.parse(from)) / 1000));
  if (s < 60) return `${s} s`;
  if (s < 3600) return s % 60 ? `${Math.floor(s / 60)} min ${String(s % 60).padStart(2, "0")} s` : `${s / 60} min`;
  const m = Math.floor((s % 3600) / 60);
  return m ? `${Math.floor(s / 3600)} h ${String(m).padStart(2, "0")} min` : `${Math.floor(s / 3600)} h`;
}

const stamp = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "medium" });
export const when = (iso: string | null | undefined) => (iso ? stamp.format(new Date(iso)) : "—");
const clock = new Intl.DateTimeFormat(undefined, { timeStyle: "medium" });
export const time = (iso: string | null | undefined) => (iso ? clock.format(new Date(iso)) : "—");

/** The last path segment of a dataset name (the full name stays next to it or in the tooltip). */
export function short(name: string): string {
  const cut = Math.max(name.lastIndexOf("/"), name.lastIndexOf("."));
  return cut > 0 && cut < name.length - 1 ? name.slice(cut + 1) : name;
}

/** A name cut to `max` characters from the left, so the distinguishing end stays: `…/staging/orders`. */
export function tail(name: string, max: number): string {
  return name.length > max ? "…" + name.slice(name.length - max + 1) : name;
}
