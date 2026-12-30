import { Database } from "bun:sqlite";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { testStores } from "./stores";
import { appRouter } from "../../src/trpc";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { bookProviders, bookTorrent } from "./book-providers";
import { rpcContext } from "./rpc";

export async function createBookSpaData(options: { managedRecording?: boolean } = {}) {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-book-spa-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.libraryRoot = root;
  settings.agents.apiKey = "fixture-only-not-a-real-key";
  repo.settings.updateSettings(settings);
  const admin = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "book-spa-admin",
    username: "librarian",
    isAdmin: true,
  });
  const reader = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "book-spa-reader",
    username: "reader",
    isAdmin: false,
  });
  repo.identity.createSession(
    admin.id,
    hashSessionToken("book-spa-admin"),
    null,
    "browser",
  );
  repo.identity.createSession(
    reader.id,
    hashSessionToken("book-spa-reader"),
    null,
    "browser",
  );
  const book = repo.catalog.createBook({
    title: "Piranesi",
    author: "Susanna Clarke",
    addedByUserId: admin.id,
  });
  repo.catalog.updateBookMetadata(book.id, {
    description:
      "The House is a world of infinite halls, a labyrinth of statues and tides. A story about the things we remember, and the worlds we make our home.",
    identifiers: { openlibrary: "/works/OL100W" },
    series: [{ key: "OL100L", name: "The House", position: "1" }],
    language: "eng",
  });
  const audioPath = path.join(root, "fixture-audio.mp3");
  const encoded = Bun.spawnSync([
    "ffmpeg",
    "-hide_banner",
    "-loglevel",
    "error",
    "-f",
    "lavfi",
    "-i",
    "sine=frequency=220:duration=1",
    "-c:a",
    "libmp3lame",
    audioPath,
  ]);
  if (encoded.exitCode !== 0)
    throw new Error(`Fixture audio encoding failed: ${encoded.stderr}`);
  const audioSize = (await Bun.file(audioPath).stat()).size;
  const manifestations = [];
  for (const label of ["Original narration", "Alternate narration"]) {
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "fixture",
      providerGuid: null,
      title: label,
      mediaType: "audio",
      infoHash:
        label === "Original narration" ? "a".repeat(40) : "b".repeat(40),
      url: "https://fixture.invalid/audio",
      status: "imported",
    });
    const manifestation = repo.assets.addManifestation({
      bookId: book.id,
      kind: "audio",
      label,
    });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime: "audio/mpeg",
      totalSize: audioSize,
      durationMs: 1000,
      sourceReleaseId: release.id,
      manifestationId: manifestation.id,
      files: [
        {
          path: audioPath,
          size: audioSize,
          start: 0,
          end: audioSize - 1,
          durationMs: 1000,
          title: label,
        },
      ],
    });
    repo.chapters.saveAnalysis({
      manifestationId: manifestation.id,
      status: "succeeded",
      source: "fixture",
      algorithmVersion: "fixture",
      fingerprint: "fixture",
      chaptersJson: JSON.stringify([
        { startTime: 0, title: `${label}: The House` },
        { startTime: 0.5, title: `${label}: The Tides` },
      ]),
      resolvedBoundaryCount: 2,
      totalBoundaryCount: 2,
      debugJson: JSON.stringify({ curation: {
        status: "completed",
        eventLogPath: "/config/chapter-curation/events.jsonl",
        traceDir: "/config/chapter-curation/traces",
        summary: { budget: { agentCallsStarted: 2, maxAgentCalls: 12 } },
      } }),
    });
    manifestations.push(manifestation);
  }
  for (const [format, mime] of [
    ["epub", "application/epub+zip"],
    ["pdf", "application/pdf"],
  ] as const) {
    const file = path.join(root, `Piranesi.${format}`);
    await writeFile(
      file,
      format === "epub"
        ? "fixture EPUB download"
        : "%PDF-1.4\nfixture PDF download",
    );
    const size = (await Bun.file(file).stat()).size;
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "fixture",
      providerGuid: null,
      title: `Piranesi ${format}`,
      mediaType: "ebook",
      infoHash: format === "epub" ? "c".repeat(40) : "d".repeat(40),
      url: "https://fixture.invalid/ebook",
      status: "imported",
    });
    const manifestation = repo.assets.addManifestation({
      bookId: book.id,
      kind: "ebook",
      label: `${format.toUpperCase()} edition`,
    });
    repo.assets.addAsset({
      bookId: book.id,
      kind: "single",
      mime,
      totalSize: size,
      sourceReleaseId: release.id,
      manifestationId: manifestation.id,
      files: [
        {
          path: file,
          size,
          start: 0,
          end: size - 1,
          durationMs: 0,
          title: "Piranesi",
        },
      ],
    });
  }
  if (options.managedRecording) {
    // The synthetic catalog entries above are playable but have no inspected
    // source. Publish a separate, requested recording through the worker so
    // the browser also exercises a real report with a live repair grant.
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
    const caller = appRouter.createCaller(rpcContext(repo, "book-spa-admin", { bookTorrentClient: client }));
    const bytes = Buffer.from(await Bun.file(audioPath).arrayBuffer());
    const title = "Piranesi Susanna Clarke English Read by Jane Reader MP3";
    const release = bookTorrent(title, title + ".mp3", bytes);
    using ports = bookProviders(client, () => [release]).ports();
    const { jobId } = await caller.book.requestAudioEdition({ bookId: book.id, edition: "narrated", narrator: "Jane Reader" });
    if (!jobId) throw Error("Missing browser edition request");
    const tick = operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings() });
    for (let turn = 0; turn < 20 && repo.jobs.getJobStatus(jobId) !== "succeeded"; turn++) {
      await tick();
      const record = client.records.get(release.infoHash);
      if (record && !record.snapshot.complete) {
        const file = record.files[0]!.path;
        await mkdir(path.dirname(file), { recursive: true });
        await writeFile(file, bytes);
        Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: bytes.length });
        repo.operations.signalTransfers();
      }
    }
    if (repo.jobs.getJobStatus(jobId) !== "succeeded") throw Error("Browser edition was not published");
  }
  const failedBook = repo.catalog.createBook({
    title: "Unloved",
    author: "Peyton Corinne",
  });
  const failed = repo.jobs.admit({kind:"book", bookId:failedBook.id, formats:["audio"]}).primary!.acquisition;
  db.run("UPDATE operations SET status='failed',failure=?,failures=1 WHERE id=?", [
    "ProwlarrHTTP429 https://provider.invalid/?apikey=NEVER-EXPOSE-THIS&mam_id=PRIVATE",
    "acquisition:"+failed.id,
  ]);

  for (let index = 1; index <= 50; index++)
    repo.catalog.createBook({
      title: `Shelf story ${String(index).padStart(2, "0")}`,
      author: "The collection",
    });
  return {
    db,
    repo,
    root,
    book,
    failedBook,
    manifestations,
    admin,
    reader,
    audioPath,
    close: async () => {
      db.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}
