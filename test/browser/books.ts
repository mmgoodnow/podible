import assert from "node:assert/strict";
import { mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright";
import { createTRPCClient, httpBatchLink } from "@trpc/client";
import type { AppRouter } from "../../src/trpc";

const server = Bun.spawn(
  [process.execPath, "run", "test/fixtures/book-spa-server.ts"],
  { stdin: "pipe", stdout: "pipe", stderr: "inherit", env: process.env },
);
const reader = server.stdout.getReader();
let output = "";
let fixture: {
  url: string;
  bookId: number;
  failedBookId: number;
  manifestationIds: number[];
  importPath: string;
};
try {
  const deadline = Date.now() + 15_000;
  while (!output.includes("BOOK_FIXTURE=")) {
    const next = await Promise.race([
      reader.read(),
      Bun.sleep(Math.max(1, deadline - Date.now())).then(() => {
        throw new Error("Book fixture startup timed out");
      }),
    ]);
    if (next.done) throw new Error(`Book fixture exited: ${output}`);
    output += new TextDecoder().decode(next.value);
  }
  fixture = JSON.parse(output.match(/BOOK_FIXTURE=(.+)/)![1]!);
} catch (error) {
  server.kill();
  throw error;
} finally {
  reader.releaseLock();
}
// Drain logs so a long browser run cannot block the server on a full pipe.
void (async () => {
  const drain = server.stdout.getReader();
  while (!(await drain.read()).done) {}
})();
const browser = await chromium.launch({
  ...(process.env.CI ? {} : { channel: "chrome" }),
  headless: true,
});
const artifacts = path.resolve("tmp/books-spa");
await mkdir(artifacts, { recursive: true });
try {
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1000 },
  });
  await context.addCookies([
    {
      name: "podible_session",
      value: "book-spa-admin",
      url: fixture.url,
      httpOnly: true,
    },
  ]);
  const client = createTRPCClient<AppRouter>({
    links: [
      httpBatchLink({
        url: new URL("/api/trpc", fixture.url).href,
        headers: { cookie: "podible_session=book-spa-admin" },
      }),
    ],
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15_000);
  const errors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("response", (response) => {
    if (response.status() >= 500)
      badResponses.push(`${response.status()} ${response.url()}`);
  });
  await page.route("https://covers.openlibrary.org/**", (route) =>
    new URL(route.request().url()).pathname === "/b/id/101-M.jpg"
      ? route.fulfill({ status: 404 })
      : route.fulfill({
          contentType: "image/svg+xml",
          body: '<svg xmlns="http://www.w3.org/2000/svg" width="200" height="300"><rect width="200" height="300" fill="#294333"/><text x="30" y="150" fill="#f4f1e9" font-family="Georgia" font-size="28">Piranesi</text></svg>',
        }),
  );

  await page.goto(new URL("/library?media=books", fixture.url).href);
  await page.getByRole("heading", { name: "Library", exact: true }).waitFor();
  const navigation = page.getByRole("navigation", { name: "Main navigation" });
  assert.equal(await navigation.getByRole("link", { name: "Settings", exact: true }).getAttribute("href"), "/settings");
  assert.equal(await navigation.locator('a[href^="/app"]').count(), 0);
  await page.locator(".book-card").nth(47).waitFor();
  assert.equal(await page.locator(".book-card").count(), 48);
  const libraryText = await page.locator("main").innerText();
  assert.doesNotMatch(libraryText, /A good story awaits|For the long way home|YOUR COLLECTION/);
  assert.ok(await page.evaluate("parseFloat(getComputedStyle(document.querySelector('h1')).fontSize) <= 32"));
  assert.ok((await page.locator(".book-card").first().boundingBox())!.y < 300, "Books should appear near the top, not below a hero banner");
  await page.screenshot({ path: path.join(artifacts, "library-desktop.png"), fullPage: false, animations: "disabled" });
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(await page.evaluate("document.documentElement.scrollWidth > innerWidth"), false);
  assert.ok((await page.locator(".book-card").first().boundingBox())!.y < 450, "Books should be visible without scrolling on mobile");
  await page.screenshot({ path: path.join(artifacts, "library-mobile.png"), fullPage: false, animations: "disabled" });
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.getByRole("button", { name: "Load more", exact: true }).click();
  await page.locator(".book-card").nth(51).waitFor();
  const documentId = await page.evaluate(() => performance.timeOrigin);
  await page.getByRole("searchbox").fill("Piranesi");
  await page.getByRole("link", { name: /Piranesi Susanna Clarke/ }).click();
  await page.getByRole("heading", { name: "Piranesi", exact: true }).waitFor();
  assert.equal(await page.locator(".eyebrow, .portrait-caption").count(), 0, "Book details must not contain decorative slogans");
  await page.getByRole("heading", { name: "Listen or download", exact: true }).waitFor();
  await page.getByRole("heading", { name: "Cover artwork", exact: true }).waitFor();
  assert.equal(
    await page.evaluate(() => performance.timeOrigin),
    documentId,
    "Book link must stay inside the SPA",
  );
  await page
    .getByLabel("Audio edition")
    .selectOption(String(fixture.manifestationIds[1]));
  await page
    .getByRole("button", { name: "Alternate narration: The House" })
    .waitFor();
  await page.reload();
  await page
    .getByRole("button", { name: "Alternate narration: The House" })
    .waitFor();
  async function bookDetail() {
    const result = await client.library.get.query({ bookId: fixture.bookId });
    assert.ok("book" in result);
    return result;
  }
  const detail = await bookDetail();
  const selectedAudio = detail.book.playback.audioOptions.find(
    (audio) => audio.manifestationId === fixture.manifestationIds[1],
  )!;
  assert.equal(
    await page.locator("audio").getAttribute("src"),
    selectedAudio.streamUrl,
  );
  assert.equal(
    await page
      .getByRole("link", { name: "Download audio", exact: true })
      .getAttribute("href"),
    selectedAudio.streamUrl,
  );
  const stream = await context.request.get(selectedAudio.streamUrl, {
    headers: { range: "bytes=0-127" },
  });
  assert.equal(
    stream.status(),
    206,
    "Actual audio range streaming must remain available",
  );
  assert.equal((await stream.body()).length, 128);
  await page
    .locator("audio")
    .evaluate((node) => (node as unknown as { play(): Promise<void> }).play());
  assert.ok(
    await page
      .locator("audio")
      .evaluate(
        (node) => (node as unknown as { readyState: number }).readyState >= 2,
      ),
  );
  await page
    .locator("audio")
    .evaluate((node) => (node as unknown as { pause(): void }).pause());
  const editions = await client.book.editions.query({ bookId: fixture.bookId });
  const pdf = editions.ebooks.find(
    (ebook) => ebook.mimeType === "application/pdf",
  )!;
  await page.getByLabel("Ebook edition").selectOption(String(pdf.assetId));
  assert.equal(
    await page
      .getByRole("link", { name: "Download PDF", exact: true })
      .getAttribute("href"),
    pdf.downloadUrl,
  );
  const downloadEvent = page.waitForEvent("download");
  await page.getByRole("link", { name: "Download PDF", exact: true }).click();
  const download = await downloadEvent;
  assert.equal(download.suggestedFilename(), "Piranesi.pdf");
  assert.match(await readFile((await download.path())!, "utf8"), /^%PDF/);

  assert.equal(await page.getByRole("link", { name: /Classic/ }).count(), 0);
  await page.getByText("Manifestation diagnostics", { exact: true }).click();
  const tree = page.getByTestId(`manifestation-${fixture.manifestationIds[1]}`);
  await tree.locator("summary").first().click();
  await tree.getByText("Chapter curation: completed", { exact: true }).waitFor();
  assert.match(await tree.innerText(), /2\/2 boundaries/);
  assert.match(await tree.innerText(), /Budget: 2\/12 agent calls/);
  assert.match(await tree.innerText(), /fixture-audio\.mp3/);
  assert.match(await tree.innerText(), /Release \d+: Alternate narration/);
  const classic = await context.request.get(new URL(`/classic/book/${fixture.bookId}`, fixture.url).href);
  assert.equal(classic.status(), 404);

  await page.screenshot({
    path: path.join(artifacts, "book-desktop.png"),
    fullPage: true,
    animations: "disabled",
  });
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(
    await page.evaluate("document.documentElement.scrollWidth > innerWidth"),
    false,
    "Book detail must not overflow on mobile",
  );
  await page.screenshot({
    path: path.join(artifacts, "book-mobile.png"),
    fullPage: true,
    animations: "disabled",
  });
  await page.setViewportSize({ width: 1440, height: 1000 });

  async function reportWrong(kind: "audio" | "ebook") {
    await page.getByRole("button", { name: "Report wrong " + kind, exact: true }).click();
    const response = page.waitForResponse(r => r.url().includes("library.reportImportIssue") &&
      r.request().method() === "POST");
    await page.getByRole("button", { name: "Confirm report", exact: true }).click();
    return response;
  }
  const success = page.getByRole("status").filter({ hasText: "Replacement requested" });
  for (const kind of ["audio","ebook"] as const) {
    // A historical copy is still playable. It cannot authorize repair of
    // another edition just because it appears in this reader's library.
    assert.equal((await reportWrong(kind)).status(), 404);
    await page.getByRole("alert").filter({ hasText: "couldn’t match this " + kind + " edition" }).waitFor();
    assert.equal(await success.count(), 0);
  }
  const managed = editions.audio.find(option => !fixture.manifestationIds.includes(option.manifestationId))!;
  assert.ok(managed);
  await page.getByLabel("Audio edition").selectOption(String(managed.manifestationId));
  const result = await reportWrong("audio");
  assert.ok(result.ok());
  const body = await result.json();
  assert.equal(body[0].result.data.releaseId, managed.releaseIds[0]);
  await success.waitFor();
  assert.doesNotMatch(await success.innerText(), /Job\s+\d+/, "Repair notice exposed a job ID");
  assert.deepEqual((await bookDetail()).assets.map(a => a.id), detail.assets.map(a => a.id),
    "Reporting must preserve every edition");
  await page.getByLabel("Audio edition").selectOption(String(fixture.manifestationIds[1]));
  await page
    .getByRole("button", { name: "Force regeneration", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Generation in progress", exact: true })
    .waitFor();
  assert.equal(
    (
      await client.library.transcriptStatus.query({
        bookId: fixture.bookId,
        manifestationId: fixture.manifestationIds[1],
      })
    ).status,
    "pending",
  );
  await page
    .getByLabel("Audio edition")
    .selectOption(String(fixture.manifestationIds[0]));
  await page
    .getByRole("button", {
      name: "Generate chapters & transcript",
      exact: true,
    })
    .click();
  await page
    .getByRole("button", { name: "Generation in progress", exact: true })
    .waitFor();
  await page
    .getByRole("button", { name: "Choose artwork", exact: true })
    .click();
  await page.getByRole("button", { name: /Use cover 12345/ }).click();
  await page
    .getByRole("status")
    .filter({ hasText: "Cover updated." })
    .waitFor();
  const cover = (await bookDetail()).book.coverUrl;
  assert.ok(cover);
  await page.reload();
  assert.equal(
    await page
      .getByRole("img", { name: "Cover of Piranesi" })
      .getAttribute("src"),
    cover,
  );
  await page
    .getByRole("button", { name: "Choose artwork", exact: true })
    .click();
  const refetchStarted = Promise.withResolvers<void>();
  const releaseRefetch = Promise.withResolvers<void>();
  let heldRefetch = false;
  const holdDetail = async (route: import("playwright").Route) => {
    if (!heldRefetch && route.request().url().includes("library.get")) {
      heldRefetch = true;
      refetchStarted.resolve();
      await releaseRefetch.promise;
    }
    await route.continue();
  };
  await page.route("**/api/trpc/**", holdDetail);
  await page.getByRole("button", { name: /Use cover 12346/ }).click();
  try {
    await Promise.race([refetchStarted.promise, Bun.sleep(10_000).then(() => { throw new Error("Cover replacement did not refresh book details"); })]);
    assert.equal(await page.getByRole("status").filter({ hasText: "Cover updated." }).count(), 0,
      "Cover success must wait for refreshed book details");
    assert.equal(await page.getByRole("button", { name: /Use cover 12346/ }).isDisabled(), true);
  } finally {
    releaseRefetch.resolve();
  }
  await page
    .getByRole("status")
    .filter({ hasText: "Cover updated." })
    .waitFor();
  const replacementCover = (await bookDetail()).book.coverUrl;
  assert.notEqual(
    replacementCover,
    cover,
    "Replacing an existing cover needs a fresh server-owned URL",
  );
  assert.equal(
    await page
      .getByRole("img", { name: "Cover of Piranesi" })
      .getAttribute("src"),
    replacementCover,
  );
  await page.unroute("**/api/trpc/**", holdDetail);

  await page.getByText("Find a specific edition", { exact: true }).click();
  await page
    .getByRole("button", { name: "Search releases", exact: true })
    .click();
  await page
    .getByRole("checkbox", { name: /Piranesi - Fixture audiobook MP3/ })
    .check();
  await page
    .getByLabel("Edition label", { exact: true })
    .fill("Browser selected edition");
  await page
    .getByRole("button", {
      name: "Acquire selected as new edition",
      exact: true,
    })
    .click();
  await page
    .getByRole("status")
    .filter({ hasText: "New edition queued" })
    .waitFor();
  await page.getByText("Import local files", { exact: true }).click();
  await page
    .getByLabel("Server path", { exact: true })
    .fill(fixture.importPath);
  await page
    .getByRole("button", { name: "Inspect files", exact: true })
    .click();
  const statusRead = page.waitForResponse(response => response.url().includes("jobs.get"));
  await page
    .getByRole("button", { name: "Import selected files", exact: true })
    .click();
  assert.ok((await statusRead).ok());
  const queued = page.getByRole("status").filter({ hasText: /Import queued · Job #\d+/ });
  const jobId = Number((await queued.innerText()).split("#")[1]);
  const { job } = await client.jobs.get.query({ jobId });
  assert.equal(job.type, "local_files");
  assert.equal(job.book_id, fixture.bookId);
  assert.equal(job.status, "queued");
  const inspect = page.getByRole("button", { name: "Inspect files", exact: true });
  assert.ok(await inspect.isDisabled());
  assert.equal(await page.getByRole("button", { name: "Import selected files" }).count(), 0);
  assert.equal(await page.getByText(/Import complete|Your edition is ready/).count(), 0);

  const releaseId = job.release_id;
  assert.ok(releaseId);
  const readEditions = () => client.book.editions.query({ bookId: fixture.bookId });
  assert.ok(!(await readEditions()).audio.some(edition => edition.releaseIds.includes(releaseId)));
  const audioOptions = page.getByLabel("Audio edition").locator("option");
  const beforeImport = await audioOptions.evaluateAll(options => options.map(option => option.getAttribute("value")));
  server.stdin.write(String(jobId));
  await server.stdin.end();
  await page.getByRole("status").filter({ hasText: `Import complete · Job #${jobId}` }).waitFor();
  assert.equal((await client.jobs.get.query({ jobId })).job.status, "succeeded");
  const imported = (await readEditions()).audio.filter(edition => edition.releaseIds.includes(releaseId));
  assert.equal(imported.length, 1);
  assert.ok(!beforeImport.includes(String(imported[0]!.manifestationId)));
  await page.getByLabel("Audio edition").locator(`option[value="${imported[0]!.manifestationId}"]`)
    .waitFor({ state: "attached" });
  assert.ok(await inspect.isEnabled());

  await page.getByRole("navigation", { name: "Main navigation" }).getByRole("link", { name: "Library", exact: true }).click();
  await page.getByRole("link", { name: "Find a book", exact: true }).click();
  await page.getByRole("heading", { name: "Find books", exact: true }).waitFor();
  const catalogText = await page.locator("main").innerText();
  assert.doesNotMatch(catalogText, /Follow your curiosity|THE NEXT GREAT READ|only the beginning|Your whole library/);
  assert.ok(await page.evaluate("parseFloat(getComputedStyle(document.querySelector('h1')).fontSize) <= 32"));
  assert.ok((await page.getByRole("searchbox").boundingBox())!.y < 330, "Catalog search should not sit below a promotional banner");
  await page
    .getByRole("searchbox", { name: "Search the book catalog" })
    .fill("provider-error");
  await page.getByRole("button", { name: "Search books", exact: true }).click();
  await page.getByRole("alert").waitFor();
  assert.equal(
    await page.getByText("No books found.", { exact: true }).count(),
    0,
    "A failed catalog search must not look empty",
  );
  await page
    .getByRole("searchbox", { name: "Search the book catalog" })
    .fill("Susanna Clarke");
  await page.getByRole("button", { name: "Search books", exact: true }).click();
  await page
    .getByRole("heading", {
      name: "Jonathan Strange & Mr Norrell",
      exact: true,
    })
    .waitFor();
  await page.waitForFunction("document.querySelector('.catalog-spine img[src$=\"/100-M.jpg?default=false\"]')?.naturalWidth === 200");
  const brokenCover = page.locator(".catalog-result").filter({ hasText: "Jonathan Strange & Mr Norrell" }).locator(".catalog-spine");
  await brokenCover.getByText("J", { exact: true }).waitFor();
  await page.screenshot({
    path: path.join(artifacts, "catalog-desktop.png"),
    fullPage: true,
    animations: "disabled",
  });
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(
    await page.evaluate("document.documentElement.scrollWidth > innerWidth"),
    false,
  );
  await page.screenshot({
    path: path.join(artifacts, "catalog-mobile.png"),
    fullPage: true,
    animations: "disabled",
  });
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page
    .locator(".catalog-result")
    .filter({
      has: page.getByRole("heading", {
        name: "Jonathan Strange & Mr Norrell",
        exact: true,
      }),
    })
    .getByRole("button", { name: "Add to library" })
    .click();
  await page.waitForURL(/\/book\/\d+$/);
  await page
    .getByRole("heading", {
      name: "Jonathan Strange & Mr Norrell",
      exact: true,
    })
    .waitFor();
  assert.match(page.url(), /\/book\/\d+$/);
  await page.getByText("Manage this book", { exact: true }).click();
  await page
    .getByRole("button", { name: "Remove from library", exact: true })
    .click();
  await page.getByRole("button", { name: "Keep book", exact: true }).click();
  await page
    .getByRole("button", { name: "Remove from library", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Remove book", exact: true })
    .click();
  await page.waitForURL(/\/library$/);
  await page.goto(new URL(`/book/${fixture.bookId}`, fixture.url).href);
  await page.getByRole("link", { name: "Susanna Clarke", exact: true }).click();
  await page
    .getByRole("heading", { name: "Susanna Clarke", exact: true })
    .waitFor();
  await page.getByRole("heading", { name: "Piranesi", exact: true }).waitFor();
  await page.goto(new URL(`/book/${fixture.bookId}`, fixture.url).href);
  await page
    .getByRole("link", { name: "The House · Book 1", exact: true })
    .click();
  await page.getByRole("heading", { name: "The House", exact: true }).waitFor();
  await page.getByRole("heading", { name: "Piranesi", exact: true }).waitFor();

  await page.goto(new URL(`/book/${fixture.failedBookId}`, fixture.url).href);
  await page
    .getByRole("heading", { name: "Provider needs attention.", exact: true })
    .waitFor();
  assert.equal(
    (await page.locator("body").innerText()).includes("NEVER-EXPOSE"),
    false,
  );
  await page
    .getByRole("button", { name: "Retry acquisition", exact: true })
    .click();
  await page
    .getByRole("status")
    .filter({ hasText: "Acquisition queued" })
    .waitFor();
  await page
    .getByRole("button", { name: "Acquisition in progress", exact: true })
    .waitFor();
  assert.equal(
    await page
      .getByRole("button", { name: "Acquisition in progress", exact: true })
      .isDisabled(),
    true,
  );

  // An in-flight library response can refresh the browser cookie. End
  // the server session before switching roles or reloading as a guest.
  async function signOut() {
    const response = await context.request.post(new URL("/logout",fixture.url).href, {
      headers: { Origin: new URL(fixture.url).origin }, maxRedirects: 0,
    });
    assert.equal(response.status(),303);
    await context.clearCookies();
  }
  await signOut();
  await context.addCookies([
    {
      name: "podible_session",
      value: "book-spa-reader",
      url: fixture.url,
      httpOnly: true,
    },
  ]);
  await page.goto(new URL(`/book/${fixture.bookId}`, fixture.url).href);
  await page.getByRole("heading", { name: "Piranesi", exact: true }).waitFor();
  assert.equal(
    await page.getByText("Find a specific edition", { exact: true }).count(),
    0,
  );
  assert.equal(await navigation.getByRole("link", { name: "Settings", exact: true }).count(), 0);
  assert.equal(await page.getByText("Manifestation diagnostics", { exact: true }).count(), 0);
  assert.equal(await page.getByRole("heading", { name: "Report a problem" }).count(), 0,
    "Only a viewer with a current request can report a wrong edition");
  const editionRequests = page.locator("section").filter({ has: page.getByRole("heading", { name: "Request an audiobook edition" }) });
  const selectedBeforeRequest = await page.getByLabel("Audio edition").inputValue();
  const dramatizedRequest = editionRequests.getByRole("button", { name: "Request Dramatized / GraphicAudio", exact: true });
  await dramatizedRequest.click();
  await editionRequests.getByText("Request queued.", { exact: false }).waitFor();
  assert.equal(await dramatizedRequest.isDisabled(), true);
  assert.equal(await editionRequests.getByRole("button", { name: "Request Narrated audiobook" }).isEnabled(), true);
  const narrated = editionRequests.getByRole("button", { name: "Request Narrated audiobook" });
  const narrator = editionRequests.getByLabel("Narrator", { exact: true });
  const language = editionRequests.getByLabel("Audio language", { exact: true });
  await narrator.fill("Jane Reader");
  await language.fill("English");
  await editionRequests.getByRole("alert").filter({ hasText: "two-letter language code" }).waitFor();
  assert.equal(await narrated.count(), 0);
  await language.fill("EN");
  await narrated.click();
  await editionRequests.getByText("Request queued.", {exact:false}).waitFor();
  assert.equal(await narrated.isDisabled(), true);
  assert.equal(await dramatizedRequest.isEnabled(), true);
  await narrator.clear();
  await language.clear();
  await editionRequests.getByText("Request queued.", {exact:false}).waitFor();
  assert.equal(await narrated.isEnabled(), true);
  assert.equal(await dramatizedRequest.isDisabled(), true);
  assert.equal(await page.getByLabel("Audio edition").inputValue(), selectedBeforeRequest);
  const forbiddenDiagnostics = await context.request.get(
    new URL(`/api/trpc/book.diagnostics?input=${encodeURIComponent(JSON.stringify({ bookId: fixture.bookId }))}`, fixture.url).href,
  );
  assert.equal(forbiddenDiagnostics.status(), 403);
  await signOut();
  await page.reload();
  await page.getByRole("link", { name: "Sign in", exact: true }).waitFor();
  assert.deepEqual(errors, [], "No uncaught browser errors");
  const expectedOutages = badResponses.filter(
    (response) =>
      response.includes("/openlibrary.search?") &&
      response.includes("provider-error"),
  );
  assert.equal(
    expectedOutages.length,
    1,
    "The deliberate catalog outage must be observed in the actual browser network",
  );
  assert.deepEqual(
    badResponses.filter((response) => !expectedOutages.includes(response)),
    [],
    "No unexpected server failures during book workflows",
  );
  console.log(
    "Book SPA Chrome acceptance passed: pagination, client navigation, deep edition links, real range/audio playback, PDF download, per-edition generation/reporting, cover persistence, manual release acquisition/import, catalog add, series, provider failure/retry, mobile, and session/admin boundaries.",
  );
} catch (error) {
  const page = browser.contexts()[0]?.pages()[0];
  if (page) {
    console.error(
      `Book browser failure at ${page.url()}:\n${await page.locator("body").innerText()}`,
    );
    await page
      .screenshot({ path: path.join(artifacts, "failure.png"), fullPage: true })
      .catch(() => {});
  }
  throw error;
} finally {
  await browser.close();
  server.kill();
  await server.exited;
}
