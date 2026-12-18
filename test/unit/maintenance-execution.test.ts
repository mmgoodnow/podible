import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { initializeApplication } from "../../src/db";
import { processCoverGenerationJob } from "../../src/library/cover-generation";
import { BooksRepo } from "../../src/repo";
import type { WorkerContext } from "../../src/worker/context";
import { processMetadataHydrationJob } from "../../src/worker/metadata-hydration";
import { processReconcileJob } from "../../src/worker/maintenance";

function context(repo: BooksRepo): WorkerContext {
  return { repo, getSettings: () => repo.getSettings(), onLog() {} };
}

test("cover resumes from generated artifact without another paid request", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "podible-cover-execution-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.updateSettings({ ...repo.getSettings(), libraryRoot: root });
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  const job = repo.createJob({ type: "cover_generation", bookId: book.id });
  let requests = 0;
  const deps = {
    generateImage: async () => { requests++; return Buffer.from("image"); },
    watermark: async (bytes: Uint8Array) => Buffer.from(bytes),
  };
  try {
    await expect(processCoverGenerationJob(context(repo), job, { ...deps,
      async watermark() { throw new Error("interruption"); },
    })).rejects.toThrow("interruption");
    expect(repo.catalog.getBookRow(book.id)?.cover_path).toBeNull();
    await processCoverGenerationJob(context(repo), job, deps);
    expect(requests).toBe(1);
    expect(await readFile(repo.catalog.getBookRow(book.id)!.cover_path!, "utf8")).toBe("image");
    expect(repo.getJob(job.id)?.status).toBe("queued");
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("cover publication preserves a user-selected cover and fences cancelled execution", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "podible-cover-fence-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.updateSettings({ ...repo.getSettings(), libraryRoot: root });
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  const job = repo.createJob({ type: "cover_generation", bookId: book.id });
  const ctx = context(repo);
  try {
    await processCoverGenerationJob(ctx, job, {
      generateImage: async () => {
        repo.catalog.updateBookMetadata(book.id, { coverPath: "/user/cover.jpg" });
        return Buffer.from("image");
      },
      watermark: async (bytes) => Buffer.from(bytes),
    });
    expect(repo.catalog.getBookRow(book.id)?.cover_path).toBe("/user/cover.jpg");
    const cancelledBook = repo.catalog.createBook({ title: "Cancelled", author: "Author" });
    const cancelledJob = repo.createJob({ type: "cover_generation", bookId: cancelledBook.id });
    const controller = new AbortController();
    ctx.assertOperationActive = () => controller.signal.throwIfAborted();
    controller.abort(new Error("cancelled"));
    await expect(processCoverGenerationJob(ctx, cancelledJob, {
      generateImage: async () => Buffer.from("image"),
      watermark: async (bytes) => Buffer.from(bytes),
    })).rejects.toThrow("cancelled");
    expect(repo.catalog.getBookRow(cancelledBook.id)?.cover_path).toBeNull();
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("metadata retry skips books already hydrated in SQLite", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  repo.catalog.updateBookMetadata(book.id, { identifiers: { openlibrary: "/works/OL123W" } });
  const job = repo.createJob({ type: "metadata_hydration" });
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
    await processMetadataHydrationJob(context(repo), job);
    const firstRequests = requests;
    expect(firstRequests).toBeGreaterThan(0);
    await processMetadataHydrationJob(context(repo), job);
    expect(requests).toBe(firstRequests);
    expect(repo.catalog.getBookRow(book.id)?.description).toBe("Saved description.");
  } finally {
    globalThis.fetch = originalFetch;
    db.close();
  }
});

test("reconciliation retry after handoff does not duplicate its import handoff", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({ title: "Book", author: "Author" });
  const release = repo.bookReleases.create({
    bookId: book.id, mediaType: "ebook", provider: "fixture", title: "Book",
    url: "https://unused.invalid", infoHash: "c".repeat(40), status: "downloaded",
  });
  const job = repo.createJob({ type: "reconcile" });
  try {
    await processReconcileJob(context(repo), job);
    expect(repo.listJobsByType("import")).toHaveLength(1);
    await processReconcileJob(context(repo), job);
    const imports = repo.listJobsByType("import");
    expect(imports).toHaveLength(1);
    expect(imports[0]?.release_id).toBe(release.id);
    repo.markJobCancelled(imports[0]!.id);
    repo.bookReleases.setStatus(release.id, "imported");
    await processReconcileJob(context(repo), job);
    expect(repo.listJobsByType("import")).toHaveLength(1);
  } finally {
    db.close();
  }
});

test("one missing metadata result does not prevent later books from hydrating", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const missing = repo.catalog.createBook({ title: "Missing", author: "Author" });
  const found = repo.catalog.createBook({ title: "Found", author: "Author" });
  repo.catalog.updateBookMetadata(found.id, { identifiers: { openlibrary: "/works/OL123W" } });
  const job = repo.createJob({ type: "metadata_hydration" });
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
    await expect(processMetadataHydrationJob(context(repo), job)).rejects.toThrow(String(missing.id));
    expect(repo.catalog.getBookRow(found.id)?.description).toBe("Found metadata.");
    expect(repo.catalog.getBookRow(missing.id)?.openlibrary_hydrated_at).toBeNull();
  } finally {
    globalThis.fetch = originalFetch;
    db.close();
  }
});
