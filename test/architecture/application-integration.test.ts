import { expect, spyOn, test } from "bun:test";
import { renameSync } from "node:fs";
import { join } from "node:path";
import type { output } from "zod";
import * as identities from "@podible/application/formats";
import * as demand from "@podible/engine/demand";
import * as feeds from "@podible/engine/feed";
import * as engine from "@podible/engine/step";
import * as availability from "../../src/db/lifecycle/availability";
import * as library from "../../src/db/lifecycle/library";
import * as registry from "../../src/media/formats";
import type { RecoveryResource, RecoveryResult } from "../../src/media/recovery-types";
import * as cleanup from "../../src/media/retention-execution";
import * as reuse from "../../src/runtime/persistence/engine-seed";
import type { catalogPage } from "../../src/rpc/library-router";
import { workerInvoker } from "../../src/worker/invoker";
import { album, offer, workId, recentPage } from "../fixtures/album";
import { fixtureMovie } from "../fixtures/movie-services";
import { type LibraryRequests, withLibrary, withPendingFeed } from "./application-integration-host";
import { novel } from "./application-mixed-host";
import { rankFamilies } from "./application-pressure";

type Page = output<typeof catalogPage>;

function disrupt(entries: readonly registry.FamilyRegistration[], family: string, mode: "missing" | "mismatched") {
  const lookup = registry.familyById;
  const entry = lookup(family, entries);
  const incomplete = entries.filter(candidate => candidate !== entry);
  if (mode === "mismatched") {
    const ordered = lookup(album.family, entries);
    if (ordered.adapter !== "ordered") throw Error("Expected ordered fixture");
    incomplete.push({ ...ordered, family, policy: { ...ordered.policy, family: "unrelated" } });
  }
  return spyOn(registry, "familyById").mockImplementation((key, registrations) =>
    lookup(key, key === family && registrations === entries ? incomplete : registrations));
}

// Match the unqualified tRPC queries issued by library search and detail pages.
function webReads({ book, filmRequest, show, episodes }: LibraryRequests, lost?: string) {
  const audio = lost !== "audio:" + book.id;
  const ebook = lost !== "ebook:" + book.id;
  const volume = {
    id: book.id, audioStatus: audio ? "imported" : "wanted", ebookStatus: ebook ? "imported" : "wanted",
    playback: {
      audio: audio ? { mimeType: "audio/mpeg", streamUrl: expect.stringContaining("/stream/") } : null,
      audioOptions: audio ? [{ mimeType: "audio/mpeg" }] : [],
      ebook: ebook ? { mimeType: "application/pdf", downloadUrl: expect.stringContaining("/ebook/") } : null,
    },
  };
  const available = lost !== "movie:" + filmRequest.targetId;
  const film = { id: filmRequest.id, targetId: filmRequest.targetId, available };
  const ready = lost !== "tv:" + show.targetId + ":" + episodes[0];
  const card = { requestId: show.requestId, availableEpisodes: ready ? 1 : 0 };
  const episodeStates = episodes.map((id, i) => ({ id, state: i ? "upcoming" : ready ? "ready" : "waiting" }));
  return [
    ["book", "library.list", { q: "Tide", limit: 48 }, { items: [volume] }],
    ["book", "library.get", { bookId: book.id }, { book: volume }],
    ["movie", "requests.list", {}, { requests: [film] }],
    ["movie", "requests.get", { requestId: film.id }, { request: film }],
    ["movie", "movies.get", { tmdbId: fixtureMovie.tmdbId }, {
      requests: [film], availableInLibrary: available, availableCopies: available ? [{ width: 1920, height: 1080 }] : [],
    }],
    ["tv", "tv.requestCards", {}, { requests: [{ ...card, episodeStates }] }],
    ["tv", "tv.myRequest", { requestId: show.requestId }, { request: { ...card, progress: { episodeStates } } }],
    ["tv", "tv.details", { tmdbId: 70 }, {
      seasons: expect.arrayContaining([expect.objectContaining({ number: 1, available: card.availableEpisodes })]),
    }],
  ] as const;
}

test("A4.1 trace registered admission discovery feeds execution and publication for every family", async () => {
  await withLibrary(async app => {
    const { f, disc, movie, tv, books } = app;
    using admission = spyOn(demand, "reserveItems");
    using polls = spyOn(feeds, "pollFeed");
    const [book, albumEntry, film, show] = app.families.descriptors;
    using editions = spyOn(book.policy, "coverage");
    using tracks = spyOn(albumEntry.policy, "coverage");
    using cuts = spyOn(film.policy, "coverage");
    using episodes = spyOn(show.policy, "coverage");
    using recent = spyOn(disc.clients.indexer, "recent").mockResolvedValue(recentPage([offer("original")]));
    using search = spyOn(disc.clients.indexer, "search").mockResolvedValueOnce([]);
    const { items } = await app.request();
    const ids = items.map(i => i.itemId).sort();
    expect(admission.mock.results.flatMap(r => r.type === "return" ? r.value.start.flat() : []).sort()).toEqual(ids);
    await app.drain();
    expect(search).toHaveBeenCalledTimes(1);
    expect(disc.registrations).toEqual([]);
    const { jobId } = await app.serve()<{ jobId: number }>("indexerFeeds.sync");
    await app.drain();
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(app.polled).toEqual(["movie", "tv", "audio", "ebook"]);
    expect(recent.mock.calls).toEqual([[album.family]]);
    expect(polls).toHaveBeenCalledTimes(5);
    expect(disc.registrations).toEqual(["original"]);
    expect([...books.adds].sort()).toEqual(app.releases.map(r => r.infoHash).sort());
    for (const provider of [movie, tv]) expect(provider.stats).toMatchObject({ searches: 1, snatches: 1, scans: 1 });

    const scopes = f.db.query<{ family: string; item: string }, []>(`
      SELECT DISTINCT w.family, m.item_id AS item FROM lifecycle_acquisition_items m
      JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_works w ON w.id=i.work_id
      JOIN lifecycle_engine_events e ON e.acquisition_id=m.acquisition_id WHERE e.decision IS NOT NULL`).all();
    for (const [entry, observed] of [[book, editions], [albumEntry, tracks], [film, cuts], [show, episodes]] as const) {
      const { family } = entry;
      const expected = items.filter(i => i.family === family).map(i => i.itemId).sort();
      const actual = scopes.filter(s => s.family === family).map(s => s.item);
      expect([...new Set(actual)].sort()).toEqual(expected);
      expect(observed.mock.calls.flatMap(([scope]) => scope.items.map(item => item.id)).sort()).toEqual(expected);
    }
    const published = f.db.query<{ item_id: string; native_id: string; id: string; status: string }, []>(`
      SELECT p.item_id,t.native_id,p.publisher_id AS id,op.status FROM lifecycle_publications p
      JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id
      JOIN operations op ON op.id='acquisition:'||p.publisher_id AND op.kind='acquisition'
      WHERE p.status='active' ORDER BY p.item_id`).all();
    expect(published.map(row => row.item_id)).toEqual(ids);
    for (const row of published) {
      const item = items.find(i => i.itemId === row.item_id)!;
      expect(row.native_id).toBe(item.hash);
      expect(row.status).toBe("done");
      const actions = f.db.query<{ kind: string }, [string]>(`
        SELECT effect.value->>'$.action.kind' AS kind FROM lifecycle_engine_events e,
          json_each(e.decision, '$.effects') effect WHERE e.acquisition_id=? ORDER BY e.turn`)
        .all(row.id).map(action => action.kind);
      const required = ["read-listings", "get-file-list", "add", "inspect", "publish"];
      let index = -1;
      for (const action of required) {
        index = actions.indexOf(action, index + 1);
        expect(index).toBeGreaterThanOrEqual(0);
      }
    }
  });

  await withPendingFeed(async (app, items, queue) => {
    const { f } = app;
    using matcher = spyOn(engine, "step");
    using admission = spyOn(demand, "reserveItems");
    await app.drain();
    const matched = f.db.query<{source_job_id: number}, []>("SELECT DISTINCT source_job_id FROM lifecycle_engine_events WHERE acquisition_id IS NULL AND event->>'$.kind'='arrived'").all().map(row => row.source_job_id);
    expect(matched.sort()).toEqual(queue.map(j => j.id).sort());
    expect(matcher.mock.calls.filter(([, input]) => input.event.kind === "arrived").length)
      .toBeGreaterThanOrEqual(matched.length);
    for (const job of queue) expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(admission.mock.results.flatMap(r => r.type === "return" ? r.value.start.flat() : []).sort()).toEqual(items.map(i => i.itemId).sort());

    // Each track has a consideration, but the two tracks share one acquisition.
    // Follow the actual retained offer, matching job and acquisition to its bytes.
    const origins = () => f.db.query<{
      item: string; source: number; feed: string; acquire: string; acquisition: string; version: string; advertised: string; native: string;
    }, []>(`
      WITH matches AS (SELECT DISTINCT release_id, source_job_id, acquisition_id FROM lifecycle_engine_deliveries)
      SELECT p.item_id item, m.source_job_id source, source.kind feed, w.family acquire, m.acquisition_id acquisition, p.version_id version,
        coalesce(i.payload_json ->> '$.infoHash', i.payload_json ->> '$.offer.transfer.nativeId') advertised, t.native_id native
      FROM matches m JOIN release_inbox i ON i.id=m.release_id JOIN operations source ON source.receipt=m.source_job_id
      JOIN lifecycle_publications p ON p.publisher_id=m.acquisition_id
      JOIN lifecycle_items li ON li.id=p.item_id JOIN lifecycle_works w ON w.id=li.work_id
      JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id
      WHERE p.status='active' ORDER BY p.item_id`).all();
    const saved = origins();
    expect(saved).toHaveLength(items.length);
    for (const { itemId, family, hash } of items) {
      const { jobs } = registry.familyById(family, app.families.descriptors);
      expect(saved.find(row => row.item === itemId)).toEqual({
        item: itemId, source: expect.any(Number), feed: jobs.feed, acquire: family, acquisition: expect.any(String),
        version: expect.any(String), advertised: hash, native: hash,
      });
    }
    expect([...new Set(saved.map(row => row.source))].sort()).toEqual(matched);
    expect(new Set(saved.map(row => row.acquisition)).size).toBe(5);

    await f.reopen();
    admission.mockClear();
    const { jobId } = await app.serve()<{ jobId: number }>("indexerFeeds.sync");
    await app.drain();
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(app.polled).toEqual(["movie", "tv", "audio", "ebook", "movie", "tv", "audio", "ebook"]);
    expect(admission).not.toHaveBeenCalled();
    expect(origins()).toEqual(saved);
    expect(f.db.query("SELECT id FROM operations WHERE receipt>? AND kind='acquisition'").values(jobId)).toEqual([]);
    expect([...app.books.addAttempts].sort()).toEqual(app.releases.map(r => r.infoHash).sort());
    expect(app.disc.registrations).toEqual(["original"]);
    for (const provider of [app.movie, app.tv]) expect(provider.stats).toMatchObject({ snatches: 1, scans: 1 });
  });
}, 30_000);

test("A4.1 reject removed registrations and dispatch bypasses before effects", async () => {
  await withLibrary(async app => {
    const { db } = app.f;
    const rpc = app.serve();
    const stored = identities.familyByStorage;
    for (const [key, method, params] of [
      ["books", "library.create", { openLibraryKey: novel.openLibraryKey }],
      ["movies", "movies.request", { tmdbId: fixtureMovie.tmdbId }],
      ["tv", "tv.request", { tmdbId: 70, seasonNumbers: [1] }],
      [album.family, "items.request", album],
    ] as const) {
      function remove<T extends identities.FamilyIdentity>(id: string, entries: readonly T[]): T;
      function remove(id: string, entries?: readonly identities.FamilyIdentity[]): identities.FamilyIdentity;
      function remove(id: string, entries: readonly identities.FamilyIdentity[] = identities.builtinIdentities) {
        return stored(id, entries.filter(entry => entry.storageFamily !== key));
      }
      using missing = spyOn(identities, "familyByStorage").mockImplementation(remove);
      await expect(rpc(method, params)).rejects.toThrow("Unsupported or ambiguous media family");
      expect(missing.mock.calls.map(([id]) => id)).toContain(key);
      expect(db.query("SELECT item_id FROM lifecycle_demands").values()).toEqual([]);
      expect(db.query("SELECT id FROM operations").values()).toEqual([]);
    }
    await app.request();
    const tick = app.worker();
    const lookup = registry.familyById;
    using invoke = spyOn(workerInvoker, "invoke");
    using search = spyOn(app.disc.clients.indexer, "search");
    for (const entry of app.families.descriptors) {
      // The wire job, active requests and providers are intact. Remove just
      // this binding at claim time, after startup validated the queued jobs.
      const kind = entry.jobs.acquire;
      db.run("UPDATE operations SET due_ms=CASE WHEN kind=? THEN 0 ELSE ? END", [kind, Date.now() + 86_400_000]);
      using resolve = spyOn(registry, "familyById").mockImplementation((key, registrations) =>
        lookup(key, registrations?.filter(candidate => candidate !== entry)));
      await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
      expect(resolve.mock.calls.map(([key]) => key)).toContain(entry.family);
      expect(invoke).not.toHaveBeenCalled();
    }
    expect(search).not.toHaveBeenCalled();
    expect(app.books.addAttempts).toEqual([]);
    expect(app.movie.stats.searches).toBe(0);
    expect(app.tv.stats.searches).toBe(0);
    expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
    expect(db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  });

  for (const mode of ["missing", "mismatched"] as const) {
    await withPendingFeed(async (app, _, queue) => {
      // Withdraw each registration after polling and restart, just before
      // the dispatcher selects evidence for that exact pending feed job.
      const { db } = app.f;
      const tick = app.worker();
      using match = spyOn(engine, "step");
      using admission = spyOn(demand, "reserveItems");
      for (const job of queue) {
        const entry = app.families.descriptors.find(e => e.jobs.feed === job.type)!;
        db.run("UPDATE operations SET due_ms=CASE WHEN receipt=? THEN 0 ELSE ? END",
          [job.id, Date.now() + 86_400_000]);
        using resolve = disrupt(app.families.descriptors, entry.family, mode);
        await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
        expect(resolve.mock.calls.map(([key]) => key)).toContain(entry.family);
        expect(db.query("SELECT failures FROM operations WHERE receipt=?").values(job.id)).toEqual([[1]]);
      }
      expect(match).not.toHaveBeenCalled();
      expect(admission).not.toHaveBeenCalled();
      expect(db.query("SELECT acquisition_id FROM lifecycle_engine_deliveries").values()).toEqual([]);
      expect(db.query("SELECT id FROM lifecycle_engine_events WHERE acquisition_id IS NULL AND decision IS NOT NULL").values()).toEqual([]);
      expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
      expect(db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
    });
  }
}, 30_000);

test("A4.2 trace verified production reads through each registered family", async () => {
  await withLibrary(async app => {
    const requested = await app.request();
    const { items } = requested;
    await app.drain();
    const rpc = app.serve();
    const browser = app.browser();
    using resolve = spyOn(registry, "familyById");
    using verified = spyOn(availability, "verifiedSelection");
    async function verifyWeb(lost?: string) {
      for (const [owner, method, params, data] of webReads(requested, lost)) {
        const entry = app.families.descriptors.find(e => e.family === owner)!;
        resolve.mockClear();
        verified.mockClear();
        expect(await browser(method, params), method).toMatchObject({ status: 200, body: { result: { data } } });
        expect(resolve.mock.calls.some(([id, entries]) => id === owner && entries === app.families.descriptors), method).toBe(true);
        expect(verified.mock.calls.some(([db, binding]) => db === app.f.db && binding === entry.identity), method).toBe(true);
      }
    }
    await verifyWeb();
    // Damage one copy at a time. All other web results must stay playable.
    for (const { itemId, family } of items) {
      if (family === album.family) continue;
      const row = app.f.db.query<{ id: string; file_manifest: string }, [string]>(`
        SELECT v.id,v.file_manifest FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
        WHERE p.item_id=? AND p.status='active'`).get(itemId)!;
      expect(row.file_manifest).toBeString();
      app.f.db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=?", [row.id]);
      await verifyWeb(itemId);
      app.f.db.run("UPDATE lifecycle_versions SET file_manifest=? WHERE id=?", [row.file_manifest, row.id]);
    }
    resolve.mockClear();
    using select = spyOn(library, "librarySelections");
    for (const entry of app.families.descriptors) {
      const { family } = entry;
      verified.mockClear();
      const ids = items.filter(i => i.family === family).map(i => i.itemId);
      const page = await rpc<Page>("library.list", { family });
      expect(page.catalog.map(row => row.itemId)).toEqual(ids);
      expect(page.catalog.every(row => row.ready && row.files.length && row.requestedByMe)).toBe(true);
      const detail = { family, workId: page.catalog[0]!.workId };
      const ready = (p: Page) => p.catalog.filter(row => row.ready);
      expect(ready(await rpc<Page>("library.get", detail))).toEqual(page.catalog);
      expect(ready(await rpc<Page>("requests.list", { family }))).toEqual(page.catalog);
      expect(resolve.mock.results.map(r => r.value)).toEqual([entry, entry, entry]);
      expect(verified.mock.calls.map(([, binding]) => binding)).toEqual([entry.identity, entry.identity, entry.identity]);
      expect(select.mock.calls.map(([, binding, user, , mine]) => [binding.family, binding.storageFamily, user, mine]))
        .toEqual([false, false, true].map(mine => [family, entry.storageFamily, app.f.user.id, mine]));

      // Break just the first version. The second book format survives, but
      // the two album tracks share a single sealed version.
      expect(app.f.db.run(`UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=(
        SELECT version_id FROM lifecycle_publications WHERE item_id=? AND status='active')`, [ids[0]!]).changes).toBe(1);
      const remaining = ids.filter((_, i) => i > 0 && family !== album.family);
      expect((await rpc<Page>("library.list", { family })).catalog.map(i => i.itemId)).toEqual(remaining);
      for (const result of [await rpc<Page>("library.get", detail), await rpc<Page>("requests.list", { family })]) {
        expect(ready(result).map(row => row.itemId)).toEqual(remaining);
        expect(result.catalog[0]).toMatchObject({ itemId: ids[0], ready: false, files: [], requestedByMe: true });
      }
      resolve.mockClear();
      select.mockClear();
    }
  });
}, 30_000);

test("A4.2 reject missing or mismatched registrations without fallback reads", async () => {
  await withLibrary(async app => {
    const requested = await app.request();
    await app.drain();
    const rpc = app.serve();
    const browser = app.browser();
    const entries = app.families.descriptors;
    for (const { family } of entries) {
      const { catalog } = await rpc<Page>("library.list", { family });
      expect(catalog[0]?.ready).toBe(true);
      for (const mode of ["missing", "mismatched"] as const) {
        using select = spyOn(library, "librarySelections");
        using resolve = disrupt(entries, family, mode);
        await expect(rpc("library.list", { family })).rejects.toThrow("not_found");
        await expect(rpc("library.get", { family, workId: catalog[0]!.workId })).rejects.toThrow("not_found");
        await expect(rpc("requests.list", { family })).rejects.toThrow("not_found");
        expect(resolve.mock.calls.map(([id]) => id)).toEqual([family, family, family]);
        for (const [owner, method, params] of webReads(requested)) {
          if (owner !== family) continue;
          resolve.mockClear();
          const { body } = await browser(method, params);
          expect(resolve.mock.calls.map(([id]) => id), method).toContain(family);
          expect(body, method).not.toHaveProperty("result");
          expect(body, method).toMatchObject({ error: { data: { path: method, code: expect.any(String) } } });
        }
        expect(select).not.toHaveBeenCalled();
      }
      expect((await rpc<Page>("library.list", { family })).catalog).toEqual(catalog);
    }
  });
}, 30_000);

test("A4.3 trace identity recovery reuse and cleanup through each registered family", async () => {
  await withLibrary(async app => {
    const { f } = app;
    const { items, ordered, book, filmRequest, show, targets } = await app.request();
    await app.drain();
    const feeds = identities.libraryFormats.map(app.retained);
    await f.reopen();
    const rpc = app.serve();
    const tick = app.worker(true);
    using seeds = spyOn(reuse, "forwardCandidates");
    for (const job of feeds) {
      // Inspect durable admissions without asking an external daemon to seed.
      f.db.run("UPDATE operations SET due_ms=? WHERE kind='torrent_reuse'", [Date.now() + 86_400_000]);
      expect(await tick()).toBe(true);
      expect(f.repo.jobs.getJobStatus(job)).toBe("succeeded");
    }
    await rpc("items.reuse", { requestId: ordered.requestId });
    expect(seeds.mock.calls.map(([, , batch]) => "scope" in batch ? [batch.scope.media,batch.scope.targetId] : [batch.grant.family,batch.grant.workId])).toEqual([
      ["movie", filmRequest.targetId], ["tv", show.targetId], ["audio", book.id], ["ebook", book.id], [album.family, workId],
    ]);
    const receipts = () => f.db.query(`SELECT r.operation_id,o.receipt,r.value_json FROM lifecycle_reuse_operations r
      JOIN operations o ON o.id='reuse:'||r.operation_id WHERE o.kind='reuse' ORDER BY o.receipt`).values();
    const saved = receipts();
    expect(saved).toHaveLength(5);
    const preview = () => rpc<{ resources: RecoveryResource[] }>("recovery.preview", { targets });
    const { resources } = await preview();
    expect(resources.map(row => row.key)).toEqual([...targets]);
    const bookRoot = join(f.root, "books/.podible/content");
    const roots = [bookRoot, bookRoot, f.contentRoot, join(f.root, "tv/objects"), join(f.root, "item-content")];
    for (const [index, row] of resources.entries()) {
      expect(row).toMatchObject({ action: "none", canonical: { state: "present" } });
      const file = join(roots[index]!, row.canonical.files[0]!.relativePath);
      expect(file.startsWith(f.root + "/")).toBe(true);
      renameSync(file, file + ".lost");
    }
    using storage = spyOn(registry, "familyByStorage");
    const loss = await preview();
    // Inventory and the pre-write fence must resolve the same registration.
    const inspected = storage.mock.results.flatMap(result => result.type === "return" ? [result.value] : []);
    const [books, disc, movie, tv] = app.families.descriptors;
    expect(inspected).toEqual([books, books, movie, tv, disc].flatMap(entry => [entry, entry]));
    expect(loss.resources.map(r => r.action)).toEqual(targets.map(() => "queue-acquisition"));
    const command = { operationId: crypto.randomUUID(), targets: loss.resources.map(({ key, revision }) =>
      ({ key, expectedRevision: revision, action: "queue-acquisition" })) };
    const recovery = await rpc<{ results: RecoveryResult[] }>("recovery.recover", command);
    expect(recovery.results.map(r => [r.key, r.status])).toEqual(targets.map(key => [key, "queued"]));
    await f.reopen();
    expect(await app.serve()<typeof recovery>("recovery.recover", command)).toEqual(recovery);
    const reservations = f.db.query(`SELECT m.item_id,w.family FROM lifecycle_acquisition_items m
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      JOIN operations op ON op.id='acquisition:'||a.id AND op.kind='acquisition'
      JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_works w ON w.id=i.work_id
      WHERE a.status='open' AND m.reserved=1 ORDER BY m.item_id`).values();
    expect(reservations).toEqual(items.map(({ itemId, family }) =>
      [itemId, family]).sort());
    expect(receipts()).toEqual(saved);
  });

  using pressure = spyOn(cleanup, "runRetentionCleanup");
  await rankFamilies();
  expect(pressure.mock.calls.length).toBeGreaterThan(0);
  for (const [work] of pressure.mock.calls) {
    expect(work.registrations.map(entry => entry.storageFamily).sort()).toEqual([album.family, "books", "movies", "tv"]);
  }
}, 30_000);

test("A4.3 reject missing families without alternate lifecycle routing", async () => {
  await withLibrary(async app => {
    const { f } = app;
    const { ordered, targets } = await app.request();
    await app.drain();
    await f.reopen();
    const rpc = app.serve();
    const tick = app.worker(true);
    const before = () => f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values();
    const published = before();
    expect(published).toHaveLength(6);
    const lookup = registry.familyByStorage;
    using pressure = spyOn(cleanup, "runRetentionCleanup");
    using seeds = spyOn(reuse, "forwardCandidates");
    for (const [i, media] of (["audio", "ebook", "movie", "tv", "album"] as const).entries()) {
      const missing = ["books", "books", "movies", "tv", album.family][i]!;
      using resolve = spyOn(registry, "familyByStorage").mockImplementation((key, registrations) =>
        lookup(key, registrations?.filter(entry => entry.storageFamily !== missing)));
      const key = targets[i]!;
      expect(await rpc("recovery.preview", { targets: [key] })).toMatchObject({
        resources: [{ key, action: "blocked", canonical: { state: "unknown" } }],
      });
      if (media === "album") {
        await expect(rpc("items.reuse", { requestId: ordered.requestId })).rejects.toThrow("Unsupported or ambiguous media family");
      } else {
        app.retained(media);
        await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
      }
      const cleanupJob = f.repo.jobs.schedule({ type: "retention_cleanup", maxAttempts: 1 });
      await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
      expect(f.repo.jobs.getJobStatus(cleanupJob.id)).toBe("failed");
      expect(resolve.mock.calls.filter(([id]) => id === missing).length).toBeGreaterThanOrEqual(3);
      expect(before()).toEqual(published);
    }
    expect(pressure).not.toHaveBeenCalled();
    expect(seeds).not.toHaveBeenCalled();
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toEqual([]);
    expect(f.db.query("SELECT * FROM lifecycle_evictions").values()).toEqual([]);
    expect(app.disc.registrations).toEqual(["original"]);
  });
}, 30_000);
