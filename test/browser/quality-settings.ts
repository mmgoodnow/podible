// Run after bun run build. Exercise the real settings page and settings RPC on an ephemeral database.
import assert from "node:assert/strict";
import { createTRPCClient, httpLink } from "@trpc/client";
import { chromium } from "playwright";
import type { AppRouter } from "../../src/trpc";

// The feed fixture provides an admin session. Auth keeps the background worker stopped.
const server = Bun.spawn([process.execPath, "run", "test/fixtures/spa-server.ts"], {
  stdout: "pipe", stderr: "inherit", env: { ...process.env, PORT: "0", FEED_FIXTURE: "1", AUTH_FIXTURE: "1",
    TV_FIXTURE: "", ADMIN_FIXTURE: "", FIXTURE_TLS_KEY: "", FIXTURE_TLS_CERT: "" },
});
let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
try {
  const reader = server.stdout.getReader();
  let output = "", origin = "";
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const timeout = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(Error("SPA fixture startup timed out")), 15_000); });
    while (!origin) {
      const part = await Promise.race([reader.read(), timeout]);
      output += new TextDecoder().decode(part.value);
      origin = /SPA_FIXTURE_URL=(\S+)/.exec(output)?.[1] ?? "";
      if (part.done && !origin) throw Error("SPA fixture exited without a URL");
    }
  } finally {
    clearTimeout(timer);
    reader.releaseLock();
  }
  origin = new URL(origin).origin;
  const session = "spa-browser-fixture";
  const rpc = createTRPCClient<AppRouter>({ links: [httpLink({ url: origin + "/api/trpc",
    headers: { cookie: `podible_session=${session}`, origin } })] });
  const policy = async () => (await rpc.settings.get.query({})).movies.qualityPolicy.tiers;
  const saved = await policy();
  browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH, headless: true });
  const context = await browser.newContext({ viewport: { width: 1280, height: 900 }, hasTouch: true });
  await context.addCookies([{ name: "podible_session", value: session, url: origin, httpOnly: true }]);
  await context.route("**/*", route => new URL(route.request().url()).origin === origin ? route.continue() : route.abort());
  const page = await context.newPage();
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  page.setDefaultTimeout(10_000);
  await page.goto(origin + "/settings?section=quality");
  const tiers = page.getByRole("list", { name: "Quality tiers" });
  await tiers.waitFor();
  const tierRows = tiers.getByRole("listitem");
  const visibleTiers = async () => Promise.all((await tierRows.all()).map(async row => ({
    resolution: Number(await row.getByLabel("Resolution").inputValue()),
    source: await row.getByLabel("Source").inputValue(),
  })));
  const ranked: { resolution: number; source: string }[] = [...saved].reverse();
  assert.deepEqual(await visibleTiers(), ranked, "The highest preference must appear first");
  await tiers.getByRole("button", { name: "Move tier 2 up", exact: true }).click();
  ranked.unshift(ranked.splice(1, 1)[0]!);
  assert.deepEqual(await visibleTiers(), ranked);
  const unknown = ranked.findIndex(tier => tier.resolution === 1080 && tier.source === "unknown");
  const web = ranked.findIndex(tier => tier.resolution === 720 && tier.source === "web");
  assert.ok(unknown >= 0 && web > unknown);
  await tiers.scrollIntoViewIfNeeded();
  const grip = (position: number) => tiers.getByRole("button", { name: `Drag tier ${position + 1}`, exact: true });
  const start = (await grip(unknown).boundingBox())!, end = (await grip(web).boundingBox())!;
  await page.mouse.move(start.x + start.width / 2, start.y + start.height / 2);
  await page.mouse.down();
  await page.mouse.move(end.x + end.width / 2, end.y + end.height / 2, { steps: 10 });
  await page.mouse.up();
  ranked.splice(web, 0, ranked.splice(unknown, 1)[0]!);
  assert.deepEqual(await visibleTiers(), ranked, "Dragging 1080p Unknown below 720p WEB must move the whole pair");
  await page.getByRole("button", { name: "Add tier", exact: true }).click();
  assert.equal(await tierRows.last().getByLabel("Resolution").getAttribute("id"), "settings-movies-qualityPolicy-tiers-0-resolution");
  await tierRows.last().getByLabel("Resolution").selectOption("2160");
  await tierRows.last().getByLabel("Source").selectOption({ label: "Unknown" });
  ranked.push({ resolution: 2160, source: "unknown" });
  assert.deepEqual(await visibleTiers(), ranked);
  assert.deepEqual(await policy(), saved, "Reordering and editing are draft-only");
  await page.getByRole("button", { name: "Save settings", exact: true }).click();
  await page.getByText("Settings saved.", { exact: true }).waitFor();
  assert.deepEqual(await policy(), [...ranked].reverse(), "The stored policy must remain low-to-high");

  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload();
  await tiers.waitFor();
  assert.deepEqual(await visibleTiers(), ranked, "Saved preferences must reopen in the same order");
  assert.equal(await page.evaluate("document.documentElement.scrollWidth > innerWidth"), false);
  await grip(web).evaluate(node => node.scrollIntoView({ block: "center" }));
  const point = async (position: number) => {
    const box = (await grip(position).boundingBox())!;
    return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  };
  const client = await context.newCDPSession(page);
  const touchDrag = async (finish: "touchEnd" | "touchCancel") => {
    await client.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [await point(web)] });
    await client.send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [await point(unknown)] });
    await client.send("Input.dispatchTouchEvent", { type: finish, touchPoints: [] });
  };
  await touchDrag("touchCancel");
  assert.deepEqual(await visibleTiers(), ranked, "A cancelled gesture must preserve the original order");
  await touchDrag("touchEnd");
  await client.detach();
  ranked.splice(unknown, 0, ranked.splice(web, 1)[0]!);
  assert.deepEqual(await visibleTiers(), ranked, "Touch dragging must restore 1080p Unknown above 720p WEB");
  await grip(unknown).press("ArrowDown");
  ranked.splice(unknown + 1, 0, ranked.splice(unknown, 1)[0]!);
  assert.deepEqual(await visibleTiers(), ranked);
  await page.getByRole("button", { name: "Save settings", exact: true }).click();
  await page.getByText("Settings saved.", { exact: true }).waitFor();
  assert.deepEqual(await policy(), [...ranked].reverse());
  await page.goto(origin + "/settings?section=integrations");
  await page.getByLabel("Radarr URL", { exact: true }).waitFor();
  await page.getByLabel("Sonarr URL", { exact: true }).waitFor();
  await page.getByLabel("TV sync interval (minutes)", { exact: true }).waitFor();
  assert.equal(await page.getByText(/lookback|cases per sync|Radarr observation|Radarr poll interval/i).count(), 0);
  assert.deepEqual(errors, []);
  console.log("Quality settings passed in Chromium with mouse, touch, keyboard and persisted server order.");
} finally {
  await browser?.close();
  server.kill("SIGTERM");
  await server.exited;
}
