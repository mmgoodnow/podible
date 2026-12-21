import assert from "node:assert/strict";
import { chromium } from "playwright";
import { baseline, simplification } from "./application-contract.json";

const keys = Object.keys(baseline.metrics);
const metrics = (i: number) => Object.fromEntries(keys.map((key, j) => [key, 100 + j * 10 + i]));
// Two historical samples, the baseline, then two reports separated by a gap.
const data = [0, 8, 16, 24, 48, 80].map((hour, i) => {
  const time = new Date(Date.UTC(2026, 11, 1, hour));
  const sha = i === 2 ? baseline.commit : String(i + 1).repeat(40);
  const tree = i === 2 ? baseline.tree : "tree" + i;
  return {
    commit: [sha, time.toISOString().slice(0, 10), "Revision " + i, tree],
    committedAt: time.getTime() / 1000,
    structural: i < 2 ? metrics(i) : i === 2 ? baseline.metrics : undefined,
    loc: [100 + i], changes: [], added: [], gone: [], entered: [], left: [],
  };
});
function audit(i: number, state: string) {
  const checks = [{ id: "A1.1", label: "Ownership", state, detail: "Fixture" }];
  const phases = [{ id: "A1", title: "Application", checks }];
  const application = { version: "v1", scopeGuard: "passed", baseline, metrics: metrics(i), phases };
  if (i === 5) {
    application.metrics.appLines = simplification.appLines - 1250;
    Object.assign(application, {simplification, version: "v2"});
  }
  return { application, rows: [], sizes: { app: 100, tests: 200 } };
}
const audits = { tree3: audit(3, "failed"), tree5: audit(5, "passed") };
const days = [{ date: data[0].commit[1], added: 1, removed: 0, changed: 0 }];
const report = {
  architecture: { data, names: ["App"], links: [] }, matrix: { audits, contracts: {}, runs: {} },
  sha: data.at(-1)!.commit[0], commits: data.length, days, pairs: [], files: { dates: [], entries: [] },
  app: { days, survival: [] }, tests: { days, survival: [] },
};

const browser = await chromium.launch(process.env.CI ? {} : { channel: "chrome" });
try {
  const page = await browser.newPage();
  page.setDefaultTimeout(5000);
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("console", msg => { if (msg.type() === "error") errors.push(msg.text()); });
  await page.route("**/*", route => {
    const path = new URL(route.request().url()).pathname;
    if (path === "/") return route.fulfill({ path: import.meta.dir + "/index.html" });
    if (path === "/charts.js") return route.fulfill({ path: import.meta.dir + path });
    if (path !== "/data.json") return route.abort();
    const current = route.request().headers()["x-history-revision"];
    return route.fulfill({ json: { status: "Watching main", report: current ? null : report } });
  });
  await page.goto("http://history.test/");
  const chart = page.locator("#app-chart");
  const trends = page.locator("#app-table [data-app-series]:has(svg:visible path[fill=none])");
  await chart.locator("svg").waitFor();
  assert.equal(await trends.count(), 11);
  const shown = await trends.evaluateAll(nodes => nodes.map(n => n.getAttribute("data-app-series")));
  assert.deepEqual(new Set(shown), new Set(keys));
  assert.equal(await page.locator("#app-scores [data-app-series] svg:visible").count(), 3);
  const removed = page.locator("#app-scores [data-app-series=removed] strong");
  assert.equal(await removed.innerText(), "1,250 / 3,000");
  assert.equal(await page.innerText("#app-trend strong"), "1,250");
  assert.equal(await page.locator("#app-phases [data-app-series] svg:visible").count(), 1);

  async function select(fraction: number, i: number, score?: string) {
    const { width, height } = (await chart.boundingBox())!;
    await chart.click({ position: { x: width * fraction, y: height / 2 } });
    const sha = data[i].commit[0].slice(0, 8);
    for (const id of ["#app-readout", "#app-revision", "#revision"]) {
      assert((await page.innerText(id)).includes(sha), `${id} should show ${sha}`);
    }
    assert.equal(await page.inputValue("#revision-range"), String(i));
    const totals = await page.locator("#app-scores button:not([data-app-series=removed]) strong").allTextContents();
    if (i !== 5) assert.equal(await removed.innerText(), "— / 3,000");
    if (score) assert.deepEqual(totals, [score, score]);
    else assert.doesNotMatch(totals.join(""), /\d/, "No score without a report");
    const cell = await page.innerText("#app-table tr:has([aria-pressed=true]) .current");
    const expected = score ? metrics(i) : data[i].structural;
    for (const text of [cell, await page.innerText("#app-trend strong")]) {
      if (expected) assert.equal(text, String(expected.rpcMethods));
      else assert.doesNotMatch(text, /\d/, "Gap must not carry a measurement");
    }
  }

  await page.click("[data-app-axis=commit]");
  await page.click("[data-app-series=passed]");
  assert.equal(await chart.getAttribute("aria-valuemin"), "3", "History alone is not a score");
  const progress = chart.locator("path[fill=none]");
  // Two isolated observations: both points should be drawn, with no connecting line.
  assert(await progress.evaluate(p => (p as SVGPathElement).getBBox().width > 0));
  assert.equal(await progress.evaluate(p => (p as SVGPathElement).getTotalLength()), 0);
  await page.click("[data-app-series=rpcMethods]");
  // 60% across is commit 3 of 0..5, but hour 48 of 80 on the time axis.
  await select(0.6, 3, "0/1");
  await page.click("[data-app-axis=time]");
  await select(0.6, 4);
  await select(0.12, 1);
  assert.match(await page.innerText("#app-readout"), /08:00/);

  await page.setViewportSize({ width: 390, height: 844 });
  await select(0.98, 5, "1/1");
  assert.equal(await trends.count(), 11);
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "Mobile overflow");
  assert.deepEqual(errors, []);
  console.log("History series UI passed");
} finally {
  await browser.close();
}
