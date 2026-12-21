import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { storesForJobs, testStores } from "../fixtures/stores";

test("cancellation fences chapter and transcript writes even when the store was obtained before cancellation", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Fixture", author: "Example" });
  const edition = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
  const input = { manifestationId: edition.id, status: "succeeded" as const,
    algorithmVersion: "1", fingerprint: "saved", source: "fixture" };
  let cancelled = false;
  const store = storesForJobs(repo.db, repo.jobs.guarded(() => {
    if (cancelled) throw new Error("cancelled");
  })).chapters;
  store.saveTranscript(input);
  store.saveAnalysis(input);
  cancelled = true;
  const late = { ...input, fingerprint: "late" };
  expect(() => store.saveAnalysis(late)).toThrow("cancelled");
  expect(() => store.saveTranscript(late)).toThrow("cancelled");
  expect(repo.chapters.analysis(edition.id)?.fingerprint).toBe("saved");
  expect(repo.chapters.transcript(edition.id)?.fingerprint).toBe("saved");

  expect(() => repo.jobs.transaction(() => {
    repo.chapters.saveTranscript(late);
    repo.chapters.saveAnalysis(late);
    throw new Error("rollback");
  })).toThrow("rollback");
  expect(store.analysis(edition.id)?.fingerprint).toBe("saved");
  expect(store.transcript(edition.id)?.fingerprint).toBe("saved");
});
