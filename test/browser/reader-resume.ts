// Run after building the SPA with bun test ./test/browser/reader-resume.ts.
// Use the real worker and generated local audio, with no outside connections.
import { chromium } from "playwright";
import { expect, test } from "bun:test";
import { hashSessionToken } from "../../src/auth";
import { exercise, originalParts, replacement } from "../architecture/lifecycle-book-upgrade";

test("the browser resumes playback across a worker crash, a live source change and a page reload", () =>
  exercise("browser-resume", async ({ app, id, poll }, f) => {
    const executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;
    const browser = await chromium.launch(executablePath ? { executablePath } : process.env.CI ? {} : { channel: "chrome" });
    const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: app.serve });
    try {
      f.repo.identity.createSession(f.user.id, hashSessionToken("reader"), new Date(Date.now() + 60_000).toISOString());
      const context = await browser.newContext();
      await context.addCookies([{ name: "podible_session", value: "reader", url: server.url.href, httpOnly: true }]);
      const page = await context.newPage();
      page.setDefaultTimeout(12_000);
      await page.route("**/*", route => new URL(route.request().url()).origin === server.url.origin
        ? route.continue() : route.abort());
      const player = page.locator("audio");
      type Player = { currentTime: number; paused: boolean; play(): Promise<void>; pause(): void };
      const restored = async () => {
        await page.waitForFunction("document.querySelector('audio')?.currentTime > 42");
        expect(await player.count()).toBe(1);
        expect(await player.evaluate(node => (node as unknown as Player).currentTime)).toBeCloseTo(42.5, 1);
        expect(await player.evaluate(node => (node as unknown as Player).paused)).toBe(true);
      };
      await page.goto(new URL("/book/" + id, server.url).href);
      await player.evaluate(async node => {
        const audio = node as unknown as Player;
        await audio.play();
        audio.pause();
        audio.currentTime = 42.5;
      });
      await page.waitForFunction("Object.keys(localStorage).some(key => key.startsWith('podible:listen:') && +localStorage[key] > 42)");
      const old = await player.getAttribute("src");
      await poll(replacement, "crash-before-extension");
      await page.reload();
      await restored();
      expect(await player.getAttribute("src")).toBe(old);
      await app.run();
      // The already open page must switch to the newly activated stream.
      await page.locator('audio:not([src=' + JSON.stringify(old) + '])').waitFor();
      await restored();
      const current = await player.getAttribute("src");
      expect(current).not.toBe(old);
      await page.reload();
      await restored();
      expect(await player.getAttribute("src")).toBe(current);
      await player.evaluate(node => (node as unknown as Player).play());
      await page.waitForFunction("document.querySelector('audio')?.currentTime > 42.8");
    } finally {
      server.stop(true);
      await browser.close();
    }
  }, { original: originalParts }), 60_000);
