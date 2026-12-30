import { active, prepareUpgrade } from "../architecture/upgrade";
import { calls } from "../architecture/lifecycle-client";
import { expect, spyOn, test } from "bun:test";
import { familyIdentity, requireFamilyIdentity } from "@podible/application/formats";
import type { Registration } from "@podible/engine/values/family";
import { familyById, familyByStorage, linkedFamilies, linkFamilies, orderedRegistration, productionFamilies, type FamilyRegistration } from "../../src/media/formats";
import type { ItemFamily, OrderedEvidence } from "../../src/media/item-family";
import { bindCatalogs, bindWorkerFamilies, workerRegistrations } from "../../src/runtime/family-host";
import { registrations } from "../../src/runtime/lifecycle-readers";
import { worker } from "../architecture/lifecycle-probes";
import { album, albumIntegrations, tracks, workId } from "../fixtures/album";
import { albumRegistration } from "../fixtures/album-family/lifecycle";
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
