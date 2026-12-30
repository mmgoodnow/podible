import { operationRow } from "./operation-row";
import assert from "node:assert/strict";
import { createPodibleFetchHandler } from "../../src/http";
import { tickJob } from "./native-worker";
import { createBookSpaData } from "./book-spa-data";
import { startMockTorznab } from "../mocks/torznab";
import { FakeBookTorrentClient, bookTorrentMetainfo } from "../mocks/book-torrent";

const data = await createBookSpaData({ managedRecording: true });
const torrent = bookTorrentMetainfo("Piranesi.mp3");
const torznab = startMockTorznab({
  results: [
    {
      title: "Piranesi - Fixture audiobook MP3",
      torrentId: "piranesi",
      size: 10,
    },
  ],
  torrents: { piranesi: torrent },
});
const settings = data.repo.settings.ensureSettings();
settings.torznab = [{ name: "fixture", baseUrl: torznab.baseUrl }];
data.repo.settings.updateSettings(settings);
const bookTorrentClient = new FakeBookTorrentClient(settings.libraryRoot);
const originalFetch = globalThis.fetch;
const picture = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64",
);
globalThis.fetch = Object.assign(
  async (
    input: Parameters<typeof fetch>[0],
    init?: Parameters<typeof fetch>[1],
  ) => {
    const url = new URL(
      input instanceof Request ? input.url : input.toString(),
    );
    if (url.hostname === "covers.openlibrary.org")
      return new Response(picture, {
        headers: { "content-type": "image/png" },
      });
    if (url.hostname === "openlibrary.org") {
      if (
        url.pathname === "/search.json" &&
        url.searchParams.get("q") === "provider-error"
      )
        return Response.json({ error: "fixture outage" }, { status: 400 });
      if (url.pathname === "/search.json")
        return Response.json({
          docs: [
            {
              key: "/works/OL100W",
              title: "Piranesi",
              author_name: ["Susanna Clarke"],
              first_publish_year: 2020,
              cover_i: 100,
              series_key: ["OL100L"],
              series_name: ["The House"],
              series_position: ["1"],
            },
            {
              key: "/works/OL101W",
              title: "Jonathan Strange & Mr Norrell",
              author_name: ["Susanna Clarke"],
              first_publish_year: 2004,
              cover_i: 101,
            },
          ],
        });
      if (url.pathname.endsWith("/editions.json"))
        return Response.json({
          entries: [
            {
              key: "/books/OL100M",
              title: "Piranesi",
              covers: [12345],
              publishers: ["Fixture Press"],
              publish_date: "2020",
            },
          ],
        });
      if (url.pathname.startsWith("/series/"))
        return Response.json({ name: "The House" });
      return Response.json({
        description: "A world of infinite halls, statues, and tides.",
        covers: [12345, 12346],
        series: [{ series: { key: "/series/OL100L" }, position: "1" }],
      });
    }
    return originalFetch(input, init);
  },
  { preconnect: originalFetch.preconnect },
);
const handler = createPodibleFetchHandler(data.repo.db, Date.now(), null, { bookTorrentClient });
const server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: handler });
console.log(
  `BOOK_FIXTURE=${JSON.stringify({ url: server.url.href, bookId: data.book.id, failedBookId: data.failedBook.id, manifestationIds: data.manifestations.map((item) => item.id), importPath: data.audioPath })}`,
);
process.on("SIGTERM", async () => {
  server.stop(true);
  torznab.stop();
  await data.close();
  process.exit(0);
});

// The browser releases just the manual import after observing it queued.
const requestedImport = (await Bun.stdin.text()).trim();
if (requestedImport) {
  const jobId = Number(requestedImport);
  assert.ok(Number.isSafeInteger(jobId) && jobId > 0);
  const { repo } = data;
  const job = repo.jobs.getJob(jobId);
  assert.ok(job?.type === "local_files" && job.book_id === data.book.id && job.status === "queued");
  assert.ok(job.release_id && repo.bookReleases.get(job.release_id)?.provider === "manual");
  const execution = operationRow(repo.db, jobId);
  assert.ok(execution);
  // Review and edition requests are also queued by this browser journey.
  // Schedule them later for this one admission, leaving live leases alone.
  const db = repo.operations["db"];
  const deferred = Date.now() + 60_000;
  const siblings = db.query<{id: string; due_ms: number}, [string, number]>(
    "SELECT id,due_ms FROM operations WHERE id<>? AND status IN ('waiting','ready') AND due_ms<?",
  ).all(execution.id, deferred);
  try {
    for (const row of siblings) db.run("UPDATE operations SET due_ms=? WHERE id=?", [deferred, row.id]);
    await tickJob({ db: repo.db, getSettings: () => repo.settings.ensureSettings() }, jobId);
  } finally {
    for (const row of siblings)
      db.run("UPDATE operations SET due_ms=? WHERE id=? AND due_ms=?", [row.due_ms, row.id, deferred]);
  }
  assert.equal(repo.jobs.getJobStatus(jobId), "succeeded");
  assert.equal(repo.bookReleases.get(job.release_id)?.status, "imported");
}
