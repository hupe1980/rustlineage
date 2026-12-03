import { live } from "./live.svelte";

/** Run `load` now, and again (debounced) whenever a live event matches `touches`. */
export function refreshing(load: () => void | Promise<void>, touches: () => (ids: string[]) => boolean): void {
  let seen = live.version;
  $effect(() => {
    load();
  });
  $effect(() => {
    const version = live.version;
    if (version === seen) return;
    const match = touches();
    const fresh = live.items.slice(0, version - seen);
    seen = version;
    if (!fresh.some((i) => match(i.touches))) return;
    const timer = setTimeout(load, 400);
    return () => clearTimeout(timer);
  });
}
