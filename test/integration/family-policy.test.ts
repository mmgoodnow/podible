import { albumUpgrade } from "../fixtures/album-upgrade";
import { expect, spyOn, test } from "bun:test";
import { familyIdentity, requireFamilyIdentity } from "@podible/application/formats";
import type { Registration } from "@podible/engine/values/family";
import { familyById, familyByStorage, linkedFamilies, linkFamilies, orderedRegistration, productionFamilies, type FamilyRegistration } from "../../src/media/formats";
import type { ItemFamily, OrderedEvidence } from "../../src/media/item-family";
import { bindCatalogs, bindWorkerFamilies, workerRegistrations } from "../../src/runtime/family-host";
import { registrations } from "../../src/worker/lifecycle/readers";
import { join } from "node:path";
import { writeFile } from "node:fs/promises";
import * as openLibrary from "../../src/library/openlibrary";
import { calls, presentFeed, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { book, scenario } from "../architecture/lifecycle-library";
import { worker } from "../architecture/lifecycle-probes";
import { fixtureMovie } from "../fixtures/movie-services";
import { paperback } from "../fixtures/paperback";
import { album, albumIntegrations, tracks, workId } from "../fixtures/album";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { bookJourney, interruptVerifiedPublication, movieJourney, tvJourney } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof fixture>>;
// Check the actual public registration types as well as the linked entries.
// Adding executable selection to either host would fail the type check.
const callbacks = ["catalog", "rank", "assess", "coverage", "publication"] as const;
type Contract = Registration | Registration["reader"] | FamilyRegistration | OrderedEvidence | ItemFamily | ItemFamily["sources"];
type DecisionHooks<T> = T extends unknown ? {
  [K in keyof T]-?: K extends "policy" ? K : K extends typeof callbacks[number]
    ? Extract<T[K], (...args: never[]) => unknown> extends never ? never : K
    : never
}[keyof T] : never;
const registrationContract: DecisionHooks<Contract> extends never ? true : never = true;

test("registrations cannot inject a second decision path", async () => {
  expect(registrationContract).toBe(true);
  await using f = await fixture();
  const {clients, policy} = albumIntegrations(f.root);
  const extra = orderedRegistration(policy);
  const families = linkFamilies([...productionFamilies, extra], clients);
  for (const entry of [...families.descriptors, ...Object.values(registrations), albumRegistration]) {
    expect(entry).not.toHaveProperty("policy");
    for (const key of callbacks) {
      // A registration may declare catalog data, never an executable policy.
      expect(typeof Reflect.get(entry, key)).not.toBe("function");
      if ("reader" in entry) expect(typeof Reflect.get(entry.reader, key)).not.toBe("function");
    }
  }
  for (const key of callbacks) {
    const forged = {...extra, descriptor: {...extra.descriptor, [key]: () => []}};
    expect(() => linkFamilies([...productionFamilies, forged], clients)).toThrow("Unregistered");
  }
});

test("the same typed registrations resolve catalog evidence in both hosts without granting provider access", async () => {
  const production = bindWorkerFamilies(linkedFamilies);
  expect(production.itemServices).toBeUndefined();
  expect(workerRegistrations(production)).toBe(linkedFamilies.descriptors);
  expect(bindCatalogs(linkedFamilies).registrations).toBe(production.registrations);
  expect(production.registrations.map(entry => entry.family)).toEqual(["book", "movie", "tv"]);
  expect(() => familyById(album.family)).toThrow("Unsupported");

  await using f = await fixture();
  const { clients, policy } = albumIntegrations(f.root);
  const installation = linkFamilies([...productionFamilies, orderedRegistration(policy)], clients);
  const worker = bindWorkerFamilies(installation);
  const registrations = workerRegistrations(worker);
  expect(registrations).toBe(installation.descriptors);
  expect(bindCatalogs(installation).registrations).toBe(registrations);
  expect(worker.itemServices!.registrations).toBe(registrations);
  expect(await worker.itemServices!.families[0]!.resolve(album.catalogId)).toEqual({workId, items: tracks});
  for (const entry of registrations) {
    expect(familyById(entry.family, registrations)).toBe(entry);
    expect(familyByStorage(entry.storageFamily, registrations)).toBe(entry);
    expect(Object.isFrozen(entry)).toBe(true);
    expect("sources" in entry || "resolve" in entry).toBe(false);
    const identity = familyIdentity(entry);
    expect(requireFamilyIdentity(identity)).toBe(identity);
    expect(structuredClone(identity)).toEqual(identity);
    expect(() => requireFamilyIdentity({ ...identity })).toThrow("Unsupported");
  }
  expect(registrations.map(entry => [entry.storageFamily, entry.jobs.acquire, entry.jobs.feed, entry.formats])).toEqual([
    ["books", "acquire", "book_feed_match", ["audio", "ebook"]],
    ["movies", "movie_acquire", "movie_feed_match", ["movie"]],
    ["tv", "tv_acquire", "tv_feed_match", ["tv"]],
    [album.family, "item_lifecycle", "torrent_reuse_feed", ["album-track"]],
  ]);
});

test("linking preserves input order, checks every registration and rejects cross-wired providers", async () => {
  await using f = await fixture();
  const { clients, policy } = albumIntegrations(f.root);
  const [book, movie, tv] = productionFamilies;
  const recording = orderedRegistration(policy);
  const shuffled = linkFamilies([tv, recording, book, movie], clients);
  const host = bindCatalogs(shuffled);
  expect(host.registrations.map(entry => entry.family)).toEqual(["tv", album.family, "book", "movie"]);
  expect(familyByStorage("tv", host.registrations)).toBe(familyById("tv"));
  expect(familyByStorage(album.family, host.registrations)).toBe(recording.descriptor);
  expect(() => linkFamilies([book, recording, tv], clients)).toThrow("built-in");
  expect(() => linkFamilies([...productionFamilies, recording, recording], clients)).toThrow("ambiguous");
  expect(() => linkFamilies([...productionFamilies, recording])).toThrow("linked together");
  expect(() => linkFamilies(productionFamilies, clients)).toThrow("linked together");
  const other = orderedRegistration(albumIntegrations(f.root).policy);
  expect(() => linkFamilies([...productionFamilies, { ...recording, evidence: other.evidence }], clients))
    .toThrow("Unregistered");
  expect(() => linkFamilies([{ ...book }, movie, tv])).toThrow("Unregistered");
});

test("identity namespaces reject aliases, ambiguous names and forged worker installations", async () => {
  await using f = await fixture();
  const { clients, policy } = albumIntegrations(f.root);
  for (const family of ["book", "books", "movie", "movies", "tv"]) {
    const provider = { ...policy, family, sources: { ...policy.sources, family } };
    const indexer = { ...clients.indexer, families: [family] };
    expect(() => linkFamilies([...productionFamilies, orderedRegistration(provider)], { ...clients, indexer })).toThrow("ambiguous");
  }
  for (const alias of ["book", "movie", "Books", "tv ", "audio", "ebook"])
    expect(() => familyByStorage(alias)).toThrow("Unsupported");
  for (const alias of ["books", "movies", "TV", "movie ", "audio", "ebook"])
    expect(() => familyById(alias)).toThrow("Unsupported");
  const book = familyById("book");
  expect(() => familyByStorage("books", [book, book])).toThrow("ambiguous");
  expect(() => familyById("book", [{ ...book }])).toThrow("Unsupported");
  expect(() => linkFamilies([...productionFamilies, orderedRegistration({ ...policy, formats: ["movie"] })], clients)).toThrow("ambiguous");
  const worker = bindWorkerFamilies(linkFamilies([...productionFamilies, orderedRegistration(policy)], clients));
  expect(() => workerRegistrations({ registrations: worker.registrations })).toThrow("Unregistered");
  expect(() => workerRegistrations({ ...worker, registrations: [...worker.registrations] })).toThrow("Unregistered");
  expect(() => workerRegistrations({ ...worker, registrations: linkedFamilies.descriptors })).toThrow("Unregistered");
});

function active(f: Host) {
  return f.db.query<{ item_id: string; version_id: string; native_id: string }, []>(`
    SELECT p.item_id, p.version_id, t.native_id FROM lifecycle_publications p
    JOIN lifecycle_file_sources s USING(item_id,version_id)
    JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id WHERE p.status='active' ORDER BY p.item_id`).all();
}

// Restart after a lost torrent registration reply and again after verified
// publication, before the reducer can activate the new version.
for (const [family, request] of [["book", bookJourney], ["movie", movieJourney], ["TV pack", tvJourney]] as const) {
  test(family + ": request-to-playback recovery preserves the selected source and publication", async () => {
    await using f = await fixture();
    let interrupted = false;
    using destination = interruptVerifiedPublication(f, () => { interrupted = true; });
    const { items, nativeId } = await request(f);
    expect(destination).toHaveBeenCalled();
    expect(interrupted).toBe(true);
    const published = active(f);
    expect(published.map(row => row.item_id)).toEqual([...items].sort());
    expect(published.every(row => row.native_id === nativeId)).toBe(true);
  }, 15000);
}

// Run the same boundary check after a real request and worker restart. The
// book and video upgrades enter through RSS, the extra catalog through RPC.
async function prepareUpgrade(f: Host, family: "book" | "movie" | "TV pack" | "synthetic album") {
  const ordered = family === "synthetic album";
  const app = await scenario(f, "reader-boundary", ordered);
  const { root } = f;
  const video = (title: string, media: "movie" | "tv", file: string): Offering =>
    ({ title, media, file, path: title + ".mkv" });
  let previous: Offering[];
  let next: Offering;
  let request: () => Promise<unknown>;
  if (family === "book") {
    const name = "Low Tide Reed English Edition 1 Translated by Robin";
    await writeFile(join(root, "original.pdf"), paperback());
    previous = [{ media: "ebook", file: "original.pdf", title: name + " PDF", path: name + ".pdf" }];
    next = { media: "ebook", file: "book.epub", title: name + " EPUB", path: name + ".epub" };
    request = () => app.rpc("library.create", { openLibraryKey: book.openLibraryKey });
  } else if (family === "movie") {
    previous = [video("A Fixture Film 2024 WEB 720p", "movie", "small.mkv")];
    next = video("A Fixture Film 2024 1080p", "movie", "video.mkv");
    request = () => app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
  } else if (family === "TV pack") {
    previous = [1, 2, 3].map(index => video("A Work S01E0" + index + " 720p", "tv", "small.mkv"));
    next = { media: "tv", title: "A Work S01 1080p", path: "A Work S01 1080p", file: "",
      members: [3, 1, 2].map(index => ({ path: "A Work S01E0" + index + " 1080p.mkv", file: "video.mkv" })) };
    request = () => app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  } else {
    const { original, upgrade } = await albumUpgrade(root, app);
    previous = [original];
    next = upgrade;
    request = () => app.rpc("items.request", albumRequest);
  }
  await app.present(previous);
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: { openlibrary: book.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const requested = await request();
  await app.run("baseline");
  const sources = previous.map(row => sourceRow(root, row).infoHash!);
  const before = active(f);
  const subjects = before.filter(row => sources.includes(row.native_id));
  expect(subjects.map(row => row.native_id).sort()).toEqual(sources.sort());
  await app.present([...previous.map(row => ({...row, visible: false})), { ...next, visible: ordered }]);
  if (ordered) {
    const { requestId } = requested as { requestId: number };
    await app.rpc("items.upgrade", { requestId });
  } else {
    await presentFeed(root, next.media, [next]);
    await app.rpc("indexerFeeds.sync", {});
  }
  return { before, subjects, nativeId: sourceRow(root, next).infoHash!, app };
}

for (const [family, format] of [
  ["book", "ebook"], ["movie", "movie"], ["TV pack", "tv"], ["synthetic album", albumRegistration.format],
] as const) {
  test(family + ": initial publication and upgrade activate only the selected sources across restart", async () => {
    await using f = await fixture();
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network call"));
    const { before, subjects, nativeId, app } = await prepareUpgrade(f, family);
    await app.run("crash");
    expect(active(f)).toEqual(before);
    await app.run();
    await f.reopen();
    const after = active(f);
    expect(after.map(row => row.item_id)).toEqual(before.map(row => row.item_id));
    for (const old of before) {
      const current = after.find(row => row.item_id === old.item_id)!;
      if (subjects.includes(old)) {
        expect(current.native_id).toBe(nativeId);
        expect(current.version_id).not.toBe(old.version_id);
      } else expect(current).toEqual(old);
    }
    expect(offline).not.toHaveBeenCalled();
  }, 30_000);

  test(family + ": failure to interpret downloaded files protects the active publication", async () => {
    await using f = await fixture();
    using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network call"));
    const { before, nativeId } = await prepareUpgrade(f, family);
    const versions = () => f.db.query("SELECT id FROM lifecycle_versions ORDER BY id").values();
    const prior = versions();
    await expect(worker(f.root, "fail-observed")).rejects.toThrow("Observed file reading interrupted");
    const log = calls(f.root);
    expect(log.filter(row => row.kind === "failed-reading").map(row => row.subject)).toEqual([format]);
    expect(log.filter(row => row.kind === "accepted").map(row => row.subject)).toContain(nativeId);
    await f.reopen();
    expect(active(f)).toEqual(before);
    expect(versions()).toEqual(prior);
    expect(f.db.query("SELECT status FROM lifecycle_acquisitions WHERE reason='upgrade'").values()).toEqual([["open"]]);
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
    expect(offline).not.toHaveBeenCalled();
  }, 30_000);
}
