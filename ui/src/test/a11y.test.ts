// Every view mounted with the API stubbed, checked by axe. Colour contrast needs layout, which happy-dom
// has not got: contrast.test.ts checks it from the tokens for both schemes instead.
import { afterEach, describe, expect, it } from "vitest";
import axe from "axe-core";
import { at, datasetHash, jobHash, runHash, settle, stubApi, teardown } from "./fixtures";

afterEach(teardown);

async function violations(root: Element): Promise<string[]> {
  const r = await axe.run(root, { rules: { "color-contrast": { enabled: false }, region: { enabled: false } } });
  return r.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`);
}

describe("accessibility", () => {
  it.each([
    ["overview", "#/"],
    ["job", jobHash],
    ["dataset", datasetHash],
    ["columns", `${datasetHash}?columns=1`],
    ["run", runHash],
    ["unknown node", "#/job/nope/nope"],
  ])("%s has no violations", async (_, hash) => {
    stubApi();
    const root = await at(hash);
    expect(await violations(root)).toEqual([]);
  });

  it("the search palette has no violations", async () => {
    stubApi();
    await at("#/");
    document.dispatchEvent(new KeyboardEvent("keydown", { key: "/", bubbles: true }));
    window.dispatchEvent(new KeyboardEvent("keydown", { key: "/" }));
    await settle();
    const input = document.querySelector<HTMLInputElement>("input[type=search]")!;
    input.value = "load";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 200));
    await settle();
    expect(document.querySelectorAll("[role=option]").length).toBe(1);
    expect(await violations(document.body)).toEqual([]);
  });

  it("every graph node is a named link, and states are words as well as colours", async () => {
    stubApi();
    const root = await at(jobHash);
    const nodes = [...root.querySelectorAll("svg a")];
    expect(nodes).toHaveLength(3);
    for (const n of nodes) expect(n.getAttribute("aria-label")).toBeTruthy();
    expect(nodes.some((n) => n.getAttribute("aria-label")!.endsWith("Failed"))).toBe(true);
  });
});
