// What the console promises about hostile event data and the server's token.
import { afterEach, describe, expect, it } from "vitest";
import { at, calls, datasetHash, jobHash, runHash, settle, stubApi, teardown, XSS } from "./fixtures";

afterEach(teardown);

describe("event data stays text", () => {
  it.each([
    ["overview", "#/"],
    ["job", jobHash],
    ["dataset", datasetHash],
    ["run", runHash],
  ])("%s renders markup from events as text", async (_, hash) => {
    stubApi();
    const root = await at(hash);
    expect(root.querySelector("img[src=x]")).toBeNull();
    expect((globalThis as { pwned?: number }).pwned).toBeUndefined();
    expect(root.textContent).toContain("<img src=x");
  });

  it("a javascript: URL in a facet is never a link", async () => {
    stubApi();
    const root = await at(jobHash);
    expect([...root.querySelectorAll("a")].some((a) => a.getAttribute("href")?.toLowerCase().includes("javascript"))).toBe(false);
    expect(root.textContent).toContain("jobs/load.py");
  });
});

describe("the token", () => {
  const TOKEN = "s3cret-token";
  const needsToken = (_: string, headers: Record<string, string>) => (headers.authorization === `Bearer ${TOKEN}` ? 200 : 401);

  async function answer(value: string | null): Promise<void> {
    await settle();
    const dialog = document.querySelector<HTMLDialogElement>("dialog.sheet")!;
    expect(dialog.open).toBe(true);
    if (value === null) {
      [...dialog.querySelectorAll("button")].find((b) => b.textContent === "Cancel")!.click();
    } else {
      const input = dialog.querySelector<HTMLInputElement>("input[type=password]")!;
      input.value = value;
      input.dispatchEvent(new Event("input", { bubbles: true }));
      await settle(1);
      dialog.querySelector("form")!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    }
    await settle();
  }

  it("is asked for on 401, sent only as a header, kept only for the session", async () => {
    stubApi(needsToken);
    const root = await at("#/");
    await answer(TOKEN);
    expect(root.textContent).toContain("Overview");
    const authed = calls.filter((c) => c.headers.authorization === `Bearer ${TOKEN}`);
    expect(authed.length).toBeGreaterThan(0);
    expect(calls.some((c) => c.url.includes(TOKEN))).toBe(false);
    expect(location.href).not.toContain(TOKEN);
    expect(sessionStorage.getItem("rustlineage.token")).toBe(TOKEN);
    expect(Object.values(localStorage).join()).not.toContain(TOKEN);
  });

  it("a stored token goes on every request, the live stream included, and in no URL", async () => {
    sessionStorage.setItem("rustlineage.token", TOKEN);
    stubApi(needsToken);
    const root = await at(jobHash);
    expect(document.querySelector<HTMLDialogElement>("dialog.sheet")!.open).toBe(false);
    expect(root.textContent).toContain("Runs");
    expect(calls.some((c) => c.url.includes("/stream"))).toBe(true);
    for (const c of calls) {
      expect(c.headers.authorization, c.url).toBe(`Bearer ${TOKEN}`);
      expect(c.url).not.toContain(TOKEN);
    }
  });

  it("a wrong token is forgotten and asked for again", async () => {
    stubApi(needsToken);
    await at("#/");
    await answer("wrong");
    expect(sessionStorage.getItem("rustlineage.token")).toBeNull();
    await answer(TOKEN);
    expect(sessionStorage.getItem("rustlineage.token")).toBe(TOKEN);
  });

  it("cancelling shows why nothing loads", async () => {
    stubApi(needsToken);
    const root = await at("#/");
    await answer(null);
    expect(root.textContent).toContain("needs a token");
  });
});

describe("views stay bounded", () => {
  it("lists the 30 most recent runs", async () => {
    stubApi();
    const root = await at(jobHash);
    expect(root.querySelectorAll(".runs tbody tr")).toHaveLength(30);
    expect(root.textContent).toContain("The 30 most recent of 40");
  });

  it("lists the last 200 events of a run", async () => {
    stubApi();
    const root = await at(runHash);
    expect(root.querySelectorAll(".events > li")).toHaveLength(200);
    expect(root.textContent).toContain("The last 200 of 1000 events");
  });

  it("collapses SQL over 40 lines and JSON over 2 KB", async () => {
    stubApi();
    const root = await at(jobHash);
    expect(root.querySelector(".sql")!.textContent!.split("\n")).toHaveLength(41);
    expect(root.textContent).toContain("Show all 60 lines");
    // A 1 MB facet: 2 KB of it rendered, the rest behind a button.
    const acme = [...root.querySelectorAll("details")].find((d) => d.textContent!.includes("acme"))!;
    expect(acme.querySelector("pre")!.textContent!.length).toBeLessThanOrEqual(2049);
    expect(acme.textContent).toMatch(/Show all \(\d{3,4} KB\)/);
  });

  it("keeps the 50 newest live events", async () => {
    const { live, push } = await import("../lib/live.svelte");
    live.items = [];
    for (let seq = 1; seq <= 60; seq++) push({ seq, time: "", kind: "job", namespace: "n", name: `j${seq}`, touches: [] });
    expect(live.items).toHaveLength(50);
    expect(live.items[0]!.seq).toBe(60);
    expect(live.items.at(-1)!.seq).toBe(11);
  });

  it("says when the server cut the graph", async () => {
    stubApi();
    const root = await at(jobHash);
    expect(root.querySelector("[role=status].notice")?.textContent).toContain("node limit");
  });
});
