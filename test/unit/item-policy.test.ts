import { expect, test } from "bun:test";
import { album, albumPolicy, tracks, workId } from "../fixtures/album-family";
import { bookFamily } from "@podible/books/family";
import { movieFamily } from "@podible/movies/family";
import { tvFamily } from "@podible/tv/family";
import type { FileRecord, ItemPolicy, ItemScope, PolicyEvidence, Work } from "@podible/engine/item";
import { factsFromVideoProbe } from "@podible/video/facts";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";

const offers = ["original", "other"].map(id => ({ id, provider: "fixture", externalId: id }));

function fixtureScope(work: Work, action: ItemScope["action"]): ItemScope {
  return { workId: work.workId, action, items: work.items.map(item => ({
    ...item, wanted: true, active: null, files: [],
  })) };
}

// No family-specific argument lists, including for the ordered/shared file cases.
function review<E extends PolicyEvidence>(family: ItemPolicy<E>, evidence: E, files: FileRecord[], id: string | number = 7) {
  const scope = fixtureScope(family.catalog(id, evidence.catalog), "initial");
  const item = scope.items[0]!;
  const ranked = family.rank(scope, offers, evidence.rank);
  const parts = ranked[0]!.map(index => offers[index]!);
  const release = family.assess(item, parts, { phase: "release" }, evidence.assess);
  const grade = family.assess(item, parts, { phase: "imported", files }, evidence.assess);
  const assignments = family.coverage(scope, files, evidence.coverage);
  const destination = family.publication(item.id, "3", evidence.publication);
  return { ranked, release, grade, assignments, destination };
}

test("registered album uses the same policy calls for both tracks on a single recording", () => {
  const catalog = {workId,items:tracks};
  const result = review(albumPolicy, {
    catalog, rank: {mirror:"mirror-a"}, assess: {current:null,recording:"original"},
    coverage: {cues:2}, publication: {formats:["album-track"]},
  }, [{ id: "disc", path: "original.flac", sizeBytes: 4096 }], album.catalogId);
  expect(result.ranked).toEqual([[0]]);
  expect(result.assignments).toEqual(catalog.items.map(item => ({ itemId: item.id, fileIds: ["disc"] })));
});

test("book formats keep distinct items and explicit part order", () => {
  expect(bookFamily.catalog(7, ["ebook", "audio"]).items.map(item => item.id)).toEqual(["ebook:7", "audio:7"]);
  const parts = ["B.mp3", "A.mp3"].map(path => ({ id: path, path, sizeBytes: 100 }));
  const result = review(bookFamily, {
    catalog: ["audio"] as const,
    rank: { query: "Title", results: [{ title: "Title epub" }, { title: "Title audiobook" }] },
    assess: { initial: [{ id: "other", mediaType: "audio", infoHash: null }] } as const,
    coverage: { explicit: true },
    publication: { id: 7, title: "Title", author: "Author" },
  }, parts);
  expect(result).toMatchObject({
    ranked: [[1], [0]], destination: "Author/Title",
    // Listing evidence can justify inspection but cannot certify the imported files.
    release: { eligibility: "needs-verification" }, grade: { eligibility: "ineligible" },
    assignments: [{ itemId: "audio:7", fileIds: ["B.mp3", "A.mp3"] }],
  });
});

const probe = { streams: [
  { codec_type: "video", codec_name: "h264", width: 1280, height: 720 },
  { codec_type: "audio", tags: { language: "eng" } },
] };
const claims = { identityVerified: true, source: "web" as const, cut: null, proper: false };
const facts = factsFromVideoProbe(probe, claims);
const files = [{ index: 4, name: "video.mkv", sizeBytes: 100, probe }];
const inspection = { policy, files, count: 1, blocked: false, complete: true };
const inventory = [{ id: "object", path: "video.mkv", sizeBytes: 100 }];
const rank = { policy, facts: [facts, { ...facts, proper: true }] };

test("video ranking defers ties; equal movie quality requires a confirmed repair", () => {
  const catalog = { targetId: 12, policyKey: "hd" };
  const work = movieFamily.catalog(7, catalog);
  expect(work.items).not.toEqual(movieFamily.catalog(7, { ...catalog, targetId: 13 }).items);
  const scope = fixtureScope(work, "upgrade");
  expect(movieFamily.rank(scope, offers, { policy, facts: [facts, facts] })).toEqual([]);
  const plan = { fileIndex: 4, facts: claims, reason: "main film" };
  const coverage = { plan, inspection, current: facts, confirmedDefect: true };
  expect(() => movieFamily.coverage(scope, inventory, { ...coverage, confirmedDefect: false })).toThrow();
  const result = review(movieFamily, {
    catalog, rank, assess: { policy, facts, current: facts, confirmedDefect: true }, coverage,
    publication: { movie: { title: "Film", tmdbId: 2 }, index: 0, extension: ".mkv" },
  }, inventory);
  expect(result.ranked).toEqual([[1], [0]]);
  expect(result.assignments).toEqual([{ itemId: "movie:12", fileIds: ["object"] }]);
  expect(result.destination).toContain("t12v3");
});

test("one file supplies two episodes without claiming the missing third", () => {
  const plan = { reason: "partial", files: [
    { fileIndex: 4, episodeIds: [10, 11], facts: claims, reason: "double episode" },
  ] };
  const coverage = { plan, inspection, reusable: false, promotion: undefined };
  const result = review(tvFamily, {
    catalog: {targetId:2,policyKey:"hd",episodeIds:[10, 11, 12]}, rank, assess: { policy, facts, current: null, confirmedDefect: false }, coverage,
    publication: { entry: { title: "Series", tvdbId: 1 }, targetId: 2,
      coordinates: [{ season: 1, episode: 1 }, { season: 1, episode: 2 }], extension: ".mkv" },
  }, inventory);
  expect(result.assignments).toEqual(["tv:2:10", "tv:2:11"].map(itemId => ({ itemId, fileIds: ["object"] })));
  expect(result.destination).toContain("S01E01-E02");
  expect(tvFamily.catalog(7,{targetId:3,policyKey:"hd",episodeIds:[10]}).items[0]!.id).toBe("tv:3:10");
  const narrower = fixtureScope(tvFamily.catalog(7, {targetId:2,policyKey:"hd",episodeIds:[10]}), "initial");
  expect(() => tvFamily.coverage(narrower, inventory, coverage)).toThrow("Unexpected video item");
});
