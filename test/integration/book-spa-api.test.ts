import { setJob, seedJob } from "../fixtures/jobs";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { expect, spyOn, test } from "bun:test";
import { createPodibleFetchHandler } from "../../src/http";
import { appRouter } from "../../src/trpc";
import { hashSessionToken } from "../../src/auth";
import { createBookSpaData } from "../fixtures/book-spa-data";
import { FakeBookTorrentClient, bookTorrentMetainfo, silentMp3 } from "../mocks/book-torrent";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { startMockTorznab } from "../mocks/torznab";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { z } from "zod";

test("tRPC HTTP responses never cache account, settings, batches, errors or rejected mutations", async () => {
  const data = await createBookSpaData();
  try {
    const handler = createPodibleFetchHandler(data.repo, Date.now());
    const get = (procedure: string, token: string | null, input: unknown = {}) => handler(new Request(
      `http://localhost/api/trpc/${procedure}?input=${encodeURIComponent(JSON.stringify(input))}`,
      { headers: token ? { cookie: `podible_session=${token}` } : {} },
    ));
    for (const [procedure, token, status] of [
      ["auth.me", "book-spa-reader", 200],
      ["auth.me", null, 401],
      ["settings.get", "book-spa-admin", 200],
      ["settings.get", "book-spa-reader", 403],
      ["settings.get", null, 401],
      ["settings.update", "book-spa-admin", 405],
      ["missing.procedure", "book-spa-admin", 404],
    ] as const) {
      const response = await get(procedure, token);
      expect(response.status).toBe(status);
      expect(response.headers.get("cache-control")).toBe("no-store");
      expect(response.headers.get("etag")).toBeNull();
      await response.body?.cancel();
    }
    const batch = await handler(new Request(
      `http://localhost/api/trpc/auth.me,settings.get?batch=1&input=${encodeURIComponent(JSON.stringify({ 0: {}, 1: {} }))}`,
      { headers: { cookie: "podible_session=book-spa-admin" } },
    ));
    expect(batch.status).toBe(200);
    expect(batch.headers.get("cache-control")).toBe("no-store");
    expect(await batch.json()).toHaveLength(2);
    const crossSiteHeaders: Record<string, string>[] = [{ origin: "https://foreign.invalid" }, { "sec-fetch-site": "cross-site" }];
    for (const headers of crossSiteHeaders) {
      const rejected = await handler(new Request("http://localhost/api/trpc/settings.update", {
        method: "POST", headers: { cookie: "podible_session=book-spa-admin", "content-type": "application/json", ...headers }, body: "{}",
      }));
      expect(rejected.status).toBe(403);
      expect(rejected.headers.get("cache-control")).toBe("no-store");
    }
    const malformed = await handler(new Request("http://localhost/api/trpc/settings.update", {
      method: "POST", headers: { cookie: "podible_session=book-spa-admin", "content-type": "application/json" },
      body: "{bad-json",
    }));
    expect(malformed.status).toBe(400);
    expect(malformed.headers.get("cache-control")).toBe("no-store");
  } finally { await data.close(); }
});

test("opaque tRPC cover URLs immediately change version after cover selection while legacy URLs revalidate", async () => {
  const data = await createBookSpaData();
  try {
    const oldPath = path.join(data.root, "first-cover.jpg");
    await writeFile(oldPath, "first-cover");
    data.repo.catalog.updateBookMetadata(data.book.id, { coverPath: oldPath });
    data.db.query("UPDATE books SET updated_at=? WHERE id=?").run("2026-01-01T00:00:00.000Z", data.book.id);
    const handler = createPodibleFetchHandler(data.repo, Date.now());
    const request = (url: string, headers: Record<string, string> = {}) => handler(new Request(new URL(url, "http://localhost").href, {
      headers: { cookie: "podible_session=book-spa-reader", ...headers },
    }));
    const bookResponse = z.object({ result: z.object({ data: z.object({ book: z.object({
      coverUrl: z.string(), updatedAt: z.string(),
    }) }) }) });
    const getBook = async () => {
      const response = await request(`http://localhost/api/trpc/library.get?input=${encodeURIComponent(JSON.stringify({ bookId: data.book.id }))}`);
      expect(response.status).toBe(200);
      expect(response.headers.get("cache-control")).toBe("no-store");
      return bookResponse.parse(await response.json()).result.data.book;
    };
    const before = await getBook();
    const oldUrl = before.coverUrl;
    const first = await request(oldUrl);
    expect(first.headers.get("cache-control")).toBe("private, max-age=86400, must-revalidate");
    const etag = first.headers.get("etag")!;
    expect(await first.text()).toBe("first-cover");
    const coverFetch = spyOn(globalThis, "fetch").mockResolvedValue(new Response("selected-cover"));
    try {
      const mutation = await handler(new Request("http://localhost/api/trpc/openlibrary.setCover", {
        method: "POST", headers: { cookie: "podible_session=book-spa-reader", "content-type": "application/json" },
        body: JSON.stringify({ bookId: data.book.id, coverId: 123 }),
      }));
      expect(mutation.status).toBe(200);
      expect(mutation.headers.get("cache-control")).toBe("no-store");
      expect(coverFetch).toHaveBeenCalledTimes(1);
      const selected = bookResponse.parse(await mutation.json()).result.data.book;
      expect(selected.coverUrl).not.toBe(oldUrl);
      expect(new URL(selected.coverUrl, "http://localhost").searchParams.get("v")).toBe(selected.updatedAt);
      expect((await getBook()).coverUrl).toBe(selected.coverUrl);
      const next = await request(selected.coverUrl, { "if-none-match": etag });
      expect(next.status).toBe(200);
      expect(next.headers.get("etag")).not.toBe(etag);
      expect(await next.text()).toBe("selected-cover");
      const stale = await request(oldUrl, { "if-none-match": etag });
      expect(stale.status).toBe(307);
      expect(stale.headers.get("cache-control")).toBe("no-store");
      expect(new URL(stale.headers.get("location")!, "http://localhost").href).toBe(new URL(selected.coverUrl, "http://localhost").href);
      const legacy = await request(`http://localhost/covers/${data.book.id}.jpg`);
      expect(legacy.headers.get("cache-control")).toBe("private, no-cache");
      expect(await legacy.text()).toBe("selected-cover");
    } finally { coverFetch.mockRestore(); }
  } finally { await data.close(); }
});

test("book client fake adds paused, guards ownership, and reuses the same managed files", async () => {
  const data = await createBookSpaData();
  try {
    const client = new FakeBookTorrentClient(data.repo.getSettings().libraryRoot);
    const metainfo = bookTorrentMetainfo("part.mp3");
    const hash = infoHashFromTorrentBytes(metainfo);
    const location = { rootId: "books", relativePath: hash };
    const ref = await client.ensureAdded({ metainfo, location });
    expect(await client.inspect(ref)).toMatchObject({ state: "inactive", complete: false, bytesDone: 0, location });
    const files = await client.files(ref);
    expect(files).toHaveLength(1);
    expect(files[0]!.path).toContain(`/.podible/downloads/${hash}/part.mp3`);
    expect(await Bun.file(files[0]!.path).text()).toHaveLength(11);
    expect(await client.ensureAdded({ metainfo, location })).toEqual(ref);
    expect(client.adds).toEqual([hash]);
    expect(await client.files(ref)).toEqual(files);
    await expect(client.ensureAdded({ metainfo, location: { ...location, relativePath: "another-torrent" } })).rejects.toThrow("location");
    await expect(client.resume({ ...ref, clientId: "rtorrent:foreign" })).rejects.toThrow("Foreign");
    await expect(client.inspect({ ...ref, nativeId: "0".repeat(40) })).rejects.toThrow("Missing");
    await client.resume(ref);
    expect(await client.inspect(ref)).toMatchObject({ state: "downloading", complete: false });
    expect(await client.inspect(ref)).toMatchObject({ state: "seeding", complete: true, bytesDone: 11 });
    await expect(client.removeRecord(ref)).rejects.toThrow("must not delete");
  } finally {
    await data.close();
  }
});

test("typed book RPC creates ordered manual editions through the private client without exposing search URLs", async () => {
  const data = await createBookSpaData();
  const a = silentMp3(), b = Buffer.concat([a, a]);
  const torrents = { a: bookTorrentMetainfo("a.mp3", a), b: bookTorrentMetainfo("b.mp3", b) };
  const hashes = [torrents.b, torrents.a].map(infoHashFromTorrentBytes);
  const torznab = startMockTorznab({
    results: ["a", "b"].map((part) => ({ title: `Piranesi Part ${part} [MP3]`, torrentId: part, size: 10 })),
    torrents,
  });
  try {
    const settings = data.repo.getSettings();
    settings.agents.apiKey = "";
    settings.torznab = [{ name: "fixture", baseUrl: torznab.baseUrl }];
    settings.rtorrent.url = "http://127.0.0.1:1/legacy-must-not-be-used";
    data.repo.updateSettings(settings);
    const bookTorrentClient = new FakeBookTorrentClient(settings.libraryRoot, {
      contents: { [hashes[0]!]: { "b.mp3": b }, [hashes[1]!]: { "a.mp3": a } },
      completeAfterPolls: 1,
    });
    const client = appRouter.createCaller({
      repo: data.repo, request: new Request("http://localhost/"), startTime: Date.now(), bookTorrentClient,
      session: data.repo.identity.getSessionByTokenHash(hashSessionToken("book-spa-reader")),
    });
    const search = await client.library.searchReleases({ bookId: data.book.id, mediaType: "audio", query: "" });
    expect(search.results).toHaveLength(2);
    expect(JSON.stringify(search)).not.toContain(torznab.baseUrl);
    expect(JSON.stringify(search)).not.toContain(".torrent");
    const indexes = ["b", "a"].map((part) => search.results.findIndex((result) => result.title.includes(`Part ${part}`)));
    const add = spyOn(bookTorrentClient, "ensureAdded");
    const inspect = spyOn(bookTorrentClient, "inspect");
    const before = data.repo.assets.listManifestationsByBook(data.book.id);
    const selection = {
      bookId: data.book.id, mediaType: "audio" as const, searchId: search.searchId, indexes,
      manifestation: { label: "Ordered private edition", editionNote: "Reader selection" },
    };
    const result = await client.library.createManifestationFromSearch(selection);
    expect(result).toEqual({ jobId: expect.any(Number), idempotent: false, parts: 2 });
    expect(data.repo.getJob(result.jobId)).toMatchObject({ type: "acquire", status: "queued", book_id: data.book.id });
    expect(await client.library.createManifestationFromSearch(selection)).toEqual({ ...result, idempotent: true });
    expect(add).not.toHaveBeenCalled();
    expect(inspect).not.toHaveBeenCalled();
    expect(bookTorrentClient.resumes).toEqual([]);

    const tick = operationDispatcher({
      repo: data.repo, getSettings: () => data.repo.getSettings(), bookTorrentClient,
      downloadNetworkAvailable: async () => true,
    });
    for (let turn = 0; turn < 10 && bookTorrentClient.adds.length < 2; turn++) {
      expect(await tick()).toBe(true);
    }
    expect(bookTorrentClient.adds).toEqual(hashes);
    expect(add).toHaveBeenCalledTimes(2);
    const editions = data.repo.assets.listManifestationsByBook(data.book.id);
    expect(editions).toHaveLength(before.length + 1);
    const edition = editions.find(row => !before.some(old => old.id === row.id))!;
    expect(edition).toMatchObject({ label: "Ordered private edition", edition_note: "Reader selection" });
    const releases = hashes.map(hash => data.repo.bookReleases.byInfoHash(hash)!);
    for (const [index, release] of releases.entries()) {
      expect(data.repo.bookTorrents.get(hashes[index]!)).toMatchObject({
        book_id: data.book.id, releaseIds: [release.id], client_id: bookTorrentClient.id,
      });
      const writers = data.repo.listReleaseDownloadJobs(release.id);
      expect(writers).toHaveLength(1);
      expect(writers[0]!.id).toBe(result.jobId);
      expect(data.repo.acquisitionParts.source(writers[0]!,release.id)).toMatchObject({
        manifestationId: edition.id, sequenceInManifestation: index,
      });
    }
    expect(await client.library.createManifestationFromSearch(selection)).toEqual({ ...result, idempotent: true });
    const firstWriter = data.repo.listReleaseDownloadJobs(releases[0]!.id)[0]!;
    for (let turn = 0; turn < 12 && data.repo.getJob(firstWriter.id)?.status !== "succeeded"; turn++) {
      if (bookTorrentClient.resumes.includes(hashes[0]!)) data.repo.operations.signalTransfers("torrent:" + hashes[0]);
      expect(await tick()).toBe(true);
    }
    expect(data.repo.getJob(firstWriter.id)?.status).toBe("succeeded");
    expect(data.repo.assets.listAssetsByManifestation(edition.id)[0]?.source_release_id).toBe(releases[0]!.id);
    const subset = await client.library.createManifestationFromSearch({
      ...selection, indexes: [indexes[0]!], manifestation: { label: null, editionNote: null },
    });
    expect(subset.parts).toBe(1);
    if (subset.jobId !== result.jobId) {
      for (let turn = 0; turn < 10 && data.repo.getJob(subset.jobId)?.status !== "succeeded"; turn++) {
        if (!await tick()) break;
      }
      expect(data.repo.getJob(subset.jobId)?.status).toBe("succeeded");
    } else {
      expect(subset.idempotent).toBe(true);
    }
    expect(data.repo.bookReleases.byInfoHash(hashes[0]!)?.id).toBe(releases[0]!.id);
    expect(data.repo.listReleaseDownloadJobs(releases[0]!.id)).toHaveLength(1);
    expect(data.repo.assets.listManifestationsByBook(data.book.id)).toHaveLength(editions.length);
    expect(add).toHaveBeenCalledTimes(2);
    expect(torznab.searches).toHaveLength(1);
  } finally {
    torznab.stop();
    await data.close();
  }
});

test("book adapters keep media URLs opaque, editions scoped, failures safe, and admin actions protected", async () => {
  const data = await createBookSpaData();
  try {
    const ctx = {
      repo: data.repo,
      request: new Request("http://localhost/book/1"),
      startTime: Date.now(),
      session: data.repo.identity.getSessionByTokenHash(
        hashSessionToken("book-spa-reader"),
      ),
    };
    const client = appRouter.createCaller(ctx);
    const editions = await client.book.editions({ bookId: data.book.id });
    expect(editions.audio).toHaveLength(2);
    expect(editions.ebooks).toHaveLength(2);
    expect(editions.ebooks[1]!.downloadUrl).toMatch(
      /^http:\/\/localhost\/ebook\/\d+$/,
    );
    const chapters = await client.book.chapters({
      bookId: data.book.id,
      manifestationId: data.manifestations[1]!.id,
    });
    expect(chapters.chapters[0]!.title).toBe("Alternate narration: The House");
    await expect(
      client.book.chapters({
        bookId: data.failedBook.id,
        manifestationId: data.manifestations[0]!.id,
      }),
    ).rejects.toThrow();
    const status = await client.book.activity({ bookId: data.failedBook.id });
    expect(status.jobs[0]!.state).toBe("needs_attention");
    expect(status.activeAcquisition).toBe(false);
    expect(JSON.stringify(status)).not.toContain("NEVER-EXPOSE");
    expect(JSON.stringify(status)).not.toContain("provider.invalid");
    expect(JSON.stringify(status)).not.toContain("mam_id");
    await expect(
      client.import.inspect({ path: data.root }),
    ).rejects.toMatchObject({ code: "FORBIDDEN" });
    await expect(
      client.library.rehydrate({ bookId: data.book.id }),
    ).rejects.toMatchObject({ code: "FORBIDDEN" });
    const anonymous = appRouter.createCaller({ ...ctx, session: null });
    await expect(
      anonymous.book.activity({ bookId: data.book.id }),
    ).rejects.toMatchObject({ code: "UNAUTHORIZED" });
    const report = await client.library.reportImportIssue({
      bookId: data.book.id,
      mediaType: "audio",
      releaseId: editions.audio[1]!.releaseIds[0],
      manifestationId: data.manifestations[1]!.id,
    });
    expect(report.action).toBe("wrong_file_review_queued");
    expect(data.repo.assets.listAssetsByBook(data.book.id)).toHaveLength(4);
    const payload = JSON.parse(data.repo.getJob(report.jobId)!.payload_json!);
    expect(payload.rejectedManifestationId).toBe(data.manifestations[1]!.id);
    const queued = await client.library.requestTranscription({
      bookId: data.book.id,
      manifestationId: data.manifestations[1]!.id,
      force: true,
    });
    expect(queued.status).toBe("pending");
    const jobPayload = JSON.parse(
      data.repo.getJob(queued.jobId!)!.payload_json!,
    );
    expect(jobPayload.manifestationId).toBe(data.manifestations[1]!.id);
    const acquire = await client.library.acquire({
      bookId: data.failedBook.id,
      media: ["audio"],
    });
    expect(acquire.jobId).toBeGreaterThan(0);
    expect(
      (await client.book.activity({ bookId: data.failedBook.id }))
        .activeAcquisition,
    ).toBe(true);
  } finally {
    await data.close();
  }
});

test("SPA routes replace classic without catching auth, RPC, media, or missing assets", async () => {
  const data = await createBookSpaData();
  try {
    const handler = createPodibleFetchHandler(data.repo, Date.now());
    const request = (pathname: string) =>
      handler(
        new Request(`http://localhost${pathname}`, {
          headers: { cookie: "podible_session=book-spa-reader" },
        }),
      );
    for (const route of [
      "/",
      "/library",
      "/add?q=Piranesi",
      "/book/1?edition=1",
      "/movies/42",
      "/requests/1",
      "/ops",
      "/series?name=The+House",
      "/author?name=Susanna+Clarke",
    ]) {
      const response = await request(route);
      expect(response.status).toBe(200);
      expect(await response.text()).toContain('<div id="root">');
    }
    const oldBook = await request("/app/book/1?edition=2");
    expect(oldBook.status).toBe(308);
    expect(oldBook.headers.get("location")).toBe("/book/1?edition=2");
    for (const path of ["/movie-shadow", "/movie-dual-write", "/tv-sync"]) {
      const oldAudit = await request(path);
      expect(oldAudit.status).toBe(308);
      expect(oldAudit.headers.get("location")).toBe("/ops");
      expect(await oldAudit.text()).not.toContain('<div id="root">');
    }
    expect((await request("/login")).status).not.toBe(404);
    for (const route of [
      "/not-a-page",
      "/classic",
      "/classic/library",
      "/classic/add?q=Piranesi",
      "/classic/book/1",
      "/app/assets/not-real.js",
      "/web-assets/not-real.js",
      "/app/not-a-page",
      "/book/not-an-id",
      "/stream/m/999999.mp3",
      "/ebook/999999",
    ])
      expect((await request(route)).status).toBe(404);
    expect(
      (await request("/api/trpc/not-a-procedure")).headers.get("content-type"),
    ).toContain("application/json");
  } finally {
    await data.close();
  }
});

test("manifestation diagnostics preserve the admin tree and bound curation debug without exposing source credentials", async () => {
  const data = await createBookSpaData();
  try {
    const context = {
      repo: data.repo,
      request: new Request("http://localhost/book/1"),
      startTime: Date.now(),
      session: data.repo.identity.getSessionByTokenHash(hashSessionToken("book-spa-admin")),
    };
    const client = appRouter.createCaller(context);
    const manifestation = data.manifestations[1]!;
    data.repo.chapters.saveAnalysis({
      manifestationId: manifestation.id, status: "succeeded", source: "fixture", algorithmVersion: "fixture",
      fingerprint: "fixture", resolvedBoundaryCount: 2, totalBoundaryCount: 3,
      debugJson: JSON.stringify({
        secret: "NEVER-EXPOSE-DEBUG",
        curation: {
          status: "completed_with_estimates", eventLogPath: "/config/curation/events.jsonl", traceDir: "/config/curation/traces",
          summary: {
            budget: { agentCallsStarted: 2, maxAgentCalls: 12, agentNodeTasksStarted: 1, maxAgentNodeTasks: 8 },
            unresolvedNodes: Array.from({ length: 15 }, (_, index) => ({ title: `Node ${index}`, failureKind: "weak_evidence", expectedStartTime: index, errors: ["Ambiguous transcript"] })),
          },
        },
      }),
    });
    const empty = data.repo.assets.addManifestation({ bookId: data.book.id, kind: "audio", label: "Pending edition" });
    const result = await client.book.diagnostics({ bookId: data.book.id });
    expect(result.manifestations).toHaveLength(5);
    expect(result.manifestations.find((item) => item.id === empty.id)?.containers).toEqual([]);
    const edition = result.manifestations.find((item) => item.id === manifestation.id)!;
    expect(edition.containers[0]?.files[0]?.path).toBe(data.audioPath);
    expect(edition.containers[0]?.release).toMatchObject({ provider: "fixture", status: "imported" });
    expect(edition.analysis).toMatchObject({ curationStatus: "completed_with_estimates", resolvedBoundaries: 2, totalBoundaries: 3, unresolvedCount: 15 });
    expect(edition.analysis?.unresolvedNodes).toHaveLength(12);
    expect(edition.analysis?.budget).toContain("2/12 agent calls");
    expect(edition.analysis?.eventLogPath).toBe("/config/curation/events.jsonl");
    expect(JSON.stringify(result)).not.toContain("NEVER-EXPOSE-DEBUG");
    expect(JSON.stringify(result)).not.toContain("https://fixture.invalid");
    await expect(client.book.diagnostics({ bookId: 999999 })).rejects.toMatchObject({ code: "NOT_FOUND" });
    const reader = appRouter.createCaller({ ...context, session: data.repo.identity.getSessionByTokenHash(hashSessionToken("book-spa-reader")) });
    await expect(reader.book.diagnostics({ bookId: data.book.id })).rejects.toMatchObject({ code: "FORBIDDEN" });
    await expect(appRouter.createCaller({ ...context, session: null }).book.diagnostics({ bookId: data.book.id })).rejects.toMatchObject({ code: "UNAUTHORIZED" });
    data.db.query("UPDATE chapter_analysis SET debug_json=? WHERE manifestation_id=?").run("{unfinished", manifestation.id);
    expect((await client.book.diagnostics({ bookId: data.book.id })).manifestations.find((item) => item.id === manifestation.id)?.analysis?.unresolvedNodes).toEqual([]);
  } finally {
    await data.close();
  }
});

test("a sleeping acquisition exposes its next attempt instead of looking stuck or offering duplicate work", async () => {
  const data = await createBookSpaData();
  try {
    const job = data.repo.createJob({ type: "acquire", bookId: data.book.id });
    const nextRunAt = new Date(Date.now() + 60_000).toISOString();
    setJob(data.repo, job.id, {status: "queued", attempt_count: 1, next_run_at: nextRunAt});
    const client = appRouter.createCaller({
      repo: data.repo,
      request: new Request("http://localhost/"),
      startTime: Date.now(),
      session: data.repo.identity.getSessionByTokenHash(
        hashSessionToken("book-spa-reader"),
      ),
    });
    const activity = await client.book.activity({ bookId: data.book.id });
    expect(activity.activeAcquisition).toBe(true);
    expect(activity.jobs[0]?.state).toBe("scheduled");
    expect(activity.jobs[0]?.nextRunAt).toBe(nextRunAt);
    expect(activity.jobs[0]?.message).toContain(
      "No need to start another acquisition",
    );
    for (let i = 0; i < 13; i++) data.repo.createJob({ type: "import", bookId: data.book.id });
    const busyActivity = await client.book.activity({ bookId: data.book.id });
    expect(busyActivity.jobs).toHaveLength(12);
    expect(busyActivity.jobs.some((entry) => entry.state === "scheduled")).toBe(false);
    expect(busyActivity.activeAcquisition).toBe(true);
  } finally {
    await data.close();
  }
});
