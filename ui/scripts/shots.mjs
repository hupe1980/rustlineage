// Screenshots of the console against `rustlineage serve --demo`, for the site and the README, and
// the site's link preview (og.png, next to the screenshots directory).
//
//   node scripts/shots.mjs [console URL] [output dir]
//
// Uses the local Chrome (set CHROME to another binary). Fails on any console error in the page.

import puppeteer from "puppeteer-core";
import { mkdir } from "node:fs/promises";
import { existsSync } from "node:fs";

const base = (process.argv[2] ?? "http://127.0.0.1:5000/ui/").replace(/\/?$/, "/");
const out = process.argv[3] ?? "../site/static/screenshots";
const chrome =
  process.env.CHROME ??
  ["/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"].find(existsSync);
if (!chrome) throw new Error("no Chrome found: set CHROME");

const ds = (ns, name) => `${encodeURIComponent(ns)}/${encodeURIComponent(name)}`;
// Each in light and dark: `name.webp` and `name-dark.webp`.
const shots = [
  { name: "overview", hash: "#/" },
  { name: "job", hash: "#/job/shop/customer_ltv" },
  { name: "columns", hash: `#/dataset/${ds("s3://shop-lake", "marts/daily_revenue")}?dir=upstream&depth=5&columns=1` },
  // The failed run of customer_ltv, reached from its runs table.
  { name: "run", hash: "#/job/shop/customer_ltv", open: ".runs a" },
];

await mkdir(out, { recursive: true });
const browser = await puppeteer.launch({ executablePath: chrome, headless: true, args: ["--hide-scrollbars"] });
const errors = [];

async function take(shot, dark, { width = 1440, height = 900, scale = 2, path }) {
  const page = await browser.newPage();
  page.on("console", (m) => m.type() === "error" && errors.push(`${shot.name}: ${m.text()}`));
  page.on("pageerror", (e) => errors.push(`${shot.name}: ${e.message}`));
  await page.setViewport({ width, height, deviceScaleFactor: scale });
  await page.emulateMediaFeatures([{ name: "prefers-color-scheme", value: dark ? "dark" : "light" }]);
  await page.goto(base + shot.hash, { waitUntil: "networkidle2" });
  await page.waitForFunction(() => !document.querySelector("[aria-busy=true]"), { timeout: 10_000 });
  if (shot.open) {
    await page.click(shot.open);
    await page.waitForFunction(() => document.querySelector(".run-view h1") && !document.querySelector("[aria-busy=true]"));
  }
  await new Promise((r) => setTimeout(r, 300));
  await page.screenshot({ path, type: path.endsWith(".webp") ? "webp" : "png", quality: path.endsWith(".webp") ? 90 : undefined });
  console.log(path);
  await page.close();
}

try {
  for (const shot of shots) {
    await take(shot, false, { path: `${out}/${shot.name}.webp` });
    await take(shot, true, { path: `${out}/${shot.name}-dark.webp` });
  }
  // The link preview, 1200×630.
  await take(shots[1], false, { width: 1200, height: 630, scale: 1, path: `${out}/../og.png` });
} finally {
  await browser.close();
}
if (errors.length) {
  console.error(errors.join("\n"));
  process.exit(1);
}
