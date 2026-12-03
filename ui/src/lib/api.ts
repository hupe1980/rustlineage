// The API, relative to the console (`…/ui/` → `…/api/v1/`), so it works under any mount prefix.
// A server started with a token: the token lives in sessionStorage only (gone with the tab's session),
// travels in the Authorization header only, and a 401 forgets it and asks again.

const KEY = "rustlineage.token";
export const BASE = "../api/v1";

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

type Asker = () => Promise<string | null>;
let ask: Asker = async () => null;

/** The console's token prompt; it resolves with the token, or null when the viewer cancels. */
export function onTokenNeeded(asker: Asker): void {
  ask = asker;
}

export function token(): string | null {
  try {
    return sessionStorage.getItem(KEY);
  } catch {
    return null;
  }
}

export function setToken(value: string | null): void {
  try {
    if (value) sessionStorage.setItem(KEY, value);
    else sessionStorage.removeItem(KEY);
  } catch {
    /* storage disabled: the token lasts as long as the page */
  }
}

export function headers(): Record<string, string> {
  const t = token();
  return t ? { authorization: `Bearer ${t}` } : {};
}

/** GET a JSON answer; on 401 ask for the token once and retry. */
export async function get<T>(path: string, init: RequestInit = {}): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    const response = await fetch(`${BASE}${path}`, { ...init, headers: { accept: "application/json", ...headers() } });
    if (response.status === 401 && attempt < 2) {
      setToken(null);
      const entered = await ask();
      if (!entered) throw new ApiError(401, "This server needs a token.");
      setToken(entered);
      continue;
    }
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      throw new ApiError(response.status, (body as { error?: string }).error ?? response.statusText);
    }
    return (await response.json()) as T;
  }
}

/** A path segment, encoded: namespaces hold `/` and `:`. */
export const seg = (value: string) => encodeURIComponent(value);
