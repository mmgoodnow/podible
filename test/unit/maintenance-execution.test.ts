import { claimOperation } from "../fixtures/operation-row";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { initializeApplication } from "../../src/db";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { writeBookRelease } from "../../src/db/lifecycle/book-attempts";
import { LostLease } from "../../src/runtime/lease";
import { libraryTask, loseLibraryReply } from "../fixtures/library-worker";
import { testStores } from "../fixtures/stores";

test("cover resumes from generated artifact without another paid request", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "podible-cover-execution-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root });
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  const job = repo.jobs.schedule({ type: "cover_generation", bookId: book.id });
  let requests = 0;
  const deps = {
    generateImage: async () => { requests++; return Buffer.from("image"); },
    watermark: async (bytes: Uint8Array) => Buffer.from(bytes),
  };
  try {
    await expect(libraryTask(db, repo, job, { coverDeps: { ...deps,
      async watermark() { throw new Error("interruption"); },
    } })).rejects.toThrow("interruption");
    expect(repo.catalog.getBookRow(book.id)?.cover_path).toBeNull();
    expect(repo.jobs.getJob(job.id)?.status).toBe("queued");
    await libraryTask(db, repo, job, { coverDeps: deps });
    expect(requests).toBe(1);
    expect(await readFile(repo.catalog.getBookRow(book.id)!.cover_path!, "utf8")).toBe("image");
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("cover publication preserves a user-selected cover and fences cancelled execution", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "podible-cover-fence-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root });
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  const job = repo.jobs.schedule({ type: "cover_generation", bookId: book.id });
  try {
    await libraryTask(db, repo, job, { coverDeps: {
      generateImage: async () => {
        repo.catalog.updateBookMetadata(book.id, { coverPath: "/user/cover.jpg" });
        return Buffer.from("image");
      },
      watermark: async (bytes) => Buffer.from(bytes),
    } });
    expect(repo.catalog.getBookRow(book.id)?.cover_path).toBe("/user/cover.jpg");
    const cancelledBook = repo.catalog.createBook({ title: "Cancelled", author: "Author" });
    const cancelledJob = repo.jobs.schedule({ type: "cover_generation", bookId: cancelledBook.id });
    await expect(libraryTask(db, repo, cancelledJob, { coverDeps: {
      generateImage: async () => {
        repo.jobs.cancel(cancelledJob.id);
        return Buffer.from("image");
      },
      watermark: async (bytes) => Buffer.from(bytes),
    } })).rejects.toThrow(LostLease);
    expect(repo.jobs.getJob(cancelledJob.id)?.status).toBe("cancelled");
    expect(repo.catalog.getBookRow(cancelledBook.id)?.cover_path).toBeNull();
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("metadata retry skips books already hydrated in SQLite", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  repo.catalog.updateBookMetadata(book.id, { identifiers: { openlibrary: "/works/OL123W" } });
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  const originalFetch = globalThis.fetch;
  let requests = 0;
  globalThis.fetch = (async (input: unknown) => {
    requests++;
    const url = new URL(String(input));
    if (url.pathname.endsWith("editions.json")) return Response.json({ entries: [] });
    if (url.pathname === "/search.json") return Response.json({ docs: [{ key: "/works/OL123W", title: "Book", author_name: ["Author"] }] });
    return Response.json({ description: "Saved description." });
  }) as typeof fetch;
  try {
    await loseLibraryReply(db, repo, job);
    const firstRequests = requests;
    expect(firstRequests).toBeGreaterThan(0);
    await libraryTask(db, repo, job);
    expect(requests).toBe(firstRequests);
    expect(repo.catalog.getBookRow(book.id)?.description).toBe("Saved description.");
  } finally {
    globalThis.fetch = originalFetch;
    db.close();
  }
});

test("reconciliation wakes the owning acquisition after lost acknowledgements without a duplicate claim", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
  const book = repo.catalog.createBook({ title: "Book", author: "Author", addedByUserId:user.id });
  const owner = repo.jobs.admit({kind:"book",bookId:book.id,formats:["ebook"]}).primary!.acquisition.id;
  writeBookRelease(db, () => {}, attempts => attempts.create({
    book_id:book.id, title:"Book", provider:"fixture", provider_guid:null,
    media_type:"ebook", info_hash:"c".repeat(40), url:"", size_bytes:100,
  }, "downloaded", new Date().toISOString(), "initial", owner));
  const run = "acquisition:" + owner;
  const job = repo.jobs.schedule({ type: "reconcile" });
  const claims = () => db.query(`SELECT s.release_id,a.id,i.item_id FROM lifecycle_release_sources s
    JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id
    WHERE i.reserved=1 AND a.status='open'`).values();
  const original = claims();
  expect(original).toEqual([[expect.any(String),owner,"ebook:"+book.id]]);
  for (const lose of [true,true,false]) {
    // Park the same owner again so every retry must deliver a real wake.
    const claim = claimOperation(repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: run })!;
    const later = Date.now() + 3_600_000;
    repo.operations.advance(claim, () => ({to:"waiting",stage:"run",deadline:later}));
    if (lose) await loseLibraryReply(db, repo, job);
    else await libraryTask(db, repo, job);
    expect(repo.operations.get(run)!.due_ms).toBeLessThan(later);
    expect(claims()).toEqual(original);
    expect(db.query("SELECT id FROM lifecycle_acquisitions").values()).toEqual([[owner]]);
    expect(db.query("SELECT id FROM operations WHERE kind!='reconcile'").values()).toEqual([[run]]);
    expect(db.query("SELECT version_id FROM lifecycle_publications").values()).toEqual([]);
  }
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
});

test("one missing metadata result does not prevent later books from hydrating", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const missing = repo.catalog.createBook({ title: "Missing", author: "Author" });
  const found = repo.catalog.createBook({ title: "Found", author: "Author" });
  repo.catalog.updateBookMetadata(found.id, { identifiers: { openlibrary: "/works/OL123W" } });
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (async (input: unknown) => {
    const url = new URL(String(input));
    if (url.pathname === "/search.json") {
      const query = url.searchParams.get("q") ?? "";
      return Response.json({ docs: query.includes("Missing") ? [] : [{ key: "/works/OL123W", title: "Found", author_name: ["Author"] }] });
    }
    if (url.pathname.endsWith("editions.json")) return Response.json({ entries: [] });
    return Response.json({ description: "Found metadata." });
  }) as typeof fetch;
  try {
    await expect(libraryTask(db, repo, job)).rejects.toThrow(String(missing.id));
    expect(repo.catalog.getBookRow(found.id)?.description).toBe("Found metadata.");
    expect(repo.catalog.getBookRow(missing.id)?.openlibrary_hydrated_at).toBeNull();
  } finally {
    globalThis.fetch = originalFetch;
    db.close();
  }
});
