import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, spyOn, test } from "bun:test";
import { familyIdentity, requireFamilyIdentity } from "@podible/application/formats";
import type { ItemPolicy, PolicyEvidence, Work } from "@podible/engine/item";
import * as activation from "@podible/engine/activation";
import { bindFamily, familyById, familyByStorage, linkedFamilies, linkFamilies, orderedRegistration, productionFamilies, type FamilyProviders } from "../../src/media/formats";
import { bindCatalogs, bindWorkerFamilies, workerRegistrations } from "../../src/runtime/family-host";
import { currentEffects } from "../../src/runtime/execution-effects";
import { itemsRouter } from "../../src/rpc/items-router";
import { dispatchUntil, prepareUpgrade, type Family } from "../architecture/upgrade";
import { album, albumClients, albumIntegrations, itemIds, offer, tracks, workId } from "../fixtures/album";
import { bookJourney, journeyClient, movieJourney, tvJourney } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof fixture>>;
const shipped = {
  book: familyById("book").policy, movie: familyById("movie").policy, "TV pack": familyById("tv").policy,
};
const methods = ["catalog", "rank", "assess", "coverage", "publication"] as const;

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
  const catalogs: FamilyProviders<Work> = {
    book: entry => entry.policy.catalog(1, entry.formats),
    movie: entry => entry.policy.catalog(2, { targetId: 3, policyKey: "hd" }),
    tv: entry => entry.policy.catalog(4, { targetId: 5, policyKey: "hd", episodeIds: [6, 7] }),
    ordered: entry => entry.policy.catalog(album.catalogId, { workId, items: tracks }),
  };
  for (const entry of registrations) {
    expect(familyById(entry.family, registrations)).toBe(entry);
    expect(familyByStorage(entry.storageFamily, registrations)).toBe(entry);
    expect(Object.isFrozen(entry)).toBe(true);
    expect("sources" in entry.policy || "resolve" in entry.policy).toBe(false);
    const identity = familyIdentity(entry);
    expect(requireFamilyIdentity(identity)).toBe(identity);
    expect(structuredClone(identity)).toEqual(identity);
    expect(() => requireFamilyIdentity({ ...identity })).toThrow("Unsupported");
  }
  expect(registrations.map(entry => {
    const work = bindFamily(entry, catalogs);
    return [entry.storageFamily, entry.jobs.acquire, entry.jobs.feed, work.items.map(item => item.id)];
  })).toEqual([
    ["books", "acquire", "book_feed_match", ["audio:1", "ebook:1"]],
    ["movies", "movie_acquire", "movie_feed_match", ["movie:3"]],
    ["tv", "tv_acquire", "tv_feed_match", ["tv:5:6", "tv:5:7"]],
    [album.family, "item_lifecycle", "torrent_reuse_feed", tracks.map(track => track.id)],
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

function observe(policy: ItemPolicy<PolicyEvidence>) {
  const spies = methods.map(name => spyOn(policy, name));
  return {
    calls() {
      const called = methods.filter((_, i) => spies[i]!.mock.calls.length > 0);
      for (const spy of spies) spy.mockClear();
      return called;
    },
    [Symbol.dispose]() { for (const spy of spies) spy.mockRestore(); },
  };
}

// Register before submitting the request so the observed instance is the one
// in the RPC context and dispatcher, not another copy of the album fixture.
function journey(f: Host, family: Family) {
  if (family !== "synthetic album")
    return { policy: shipped[family], start: () => prepareUpgrade(f, family, false) };
  const disc = albumClients(f.root);
  const services = { itemServices: disc.services };
  return {
    policy: familyById(album.family, services.itemServices.registrations).policy,
    async start() {
      const token = rpcToken(f.repo, f.user.id);
      const ctx = () => rpcContext(f.repo, token, services);
      const request = await ctx().execute(itemsRouter.routes.request, album);
      await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(f.repo.jobs.acquisitionReceipt(request.acquisitionId!)) === "succeeded");
      const upgrade = await ctx().execute(itemsRouter.routes.upgrade, { requestId: request.requestId });
      return { services, items: itemIds, job: f.repo.jobs.acquisitionReceipt(upgrade.acquisitionId!), nativeId: offer("remaster").transfer.nativeId };
    },
  };
}

function active(f: Host) {
  return f.db.query<{ item_id: string; version_id: string; native_id: string }, []>(`
    SELECT p.item_id, p.version_id, t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins o USING(version_id)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id WHERE p.status='active' ORDER BY p.item_id`).all();
}

// Exercise the request routers as well as the feed and season-promotion
// setups used below. These journeys also restart after a lost client reply.
for (const [family, request] of [["book", bookJourney], ["movie", movieJourney], ["TV pack", tvJourney]] as const) {
  test(family + ": registered policy participates in request-to-playback recovery", async () => {
    await using f = await fixture();
    using trace = observe(shipped[family]);
    // The shared journey expects a lease loss after real destination proof,
    // before promotion. Leave the proof and the production fence intact.
    const prove = activation.destinationResult;
    let interrupted = false;
    using destination = spyOn(activation, "destinationResult").mockImplementation((bindings, evidence) => {
      const result = prove(bindings, evidence);
      if (!interrupted && result.status === "ready") {
        interrupted = true;
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [currentEffects()!.runId]);
      }
      return result;
    });
    const { items, nativeId } = await request(f);
    expect(destination).toHaveBeenCalled();
    expect(interrupted).toBe(true);
    const published = active(f);
    expect(published.map(row => row.item_id)).toEqual([...items].sort());
    expect(published.every(row => row.native_id === nativeId)).toBe(true);
    expect(trace.calls()).toEqual([...methods]);
  }, 15000);
}

for (const family of ["book", "movie", "TV pack", "synthetic album"] as const) {
  test(family + ": dispatcher uses registered policy on initial publication and upgrade", async () => {
    await using f = await fixture();
    const { policy, start } = journey(f, family);
    using trace = observe(policy);
    const { services, items, job, nativeId } = await start();
    const initial = trace.calls();
    const before = active(f);
    expect(before.map(row => row.item_id)).toEqual([...items].sort());
    await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job) === "succeeded");
    const upgrade = trace.calls();
    await f.reopen();
    const after = active(f);
    expect(after.map(row => row.item_id)).toEqual([...items].sort());
    expect(after.every(row => row.native_id === nativeId && !before.some(old => old.version_id === row.version_id))).toBe(true);
    expect({ initial, upgrade }).toEqual({ initial: [...methods], upgrade: [...methods] });
  }, 15000);

  test(family + ": coverage denial prevents replacement of the active publication", async () => {
    await using f = await fixture();
    const { policy, start } = journey(f, family);
    const { services, items, job, nativeId } = await start();
    const before = active(f);
    expect(before.map(row => row.item_id)).toEqual([...items].sort());
    const versions = () => f.db.query("SELECT id FROM lifecycle_versions ORDER BY id").values();
    const prior = versions();
    const denial = "coverage denied " + crypto.randomUUID();
    const coverage = spyOn(policy, "coverage").mockImplementation(() => { throw Error(denial); });
    try {
      const client = journeyClient(services);
      const failure = await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job) === "succeeded")
        .then(() => null, (error: unknown) => error);
      const transfer = await client.inspect({ clientId: client.id, nativeId });
      expect(transfer.complete).toBe(true);
      await f.reopen();
      expect({ denied: coverage.mock.calls.length > 0, active: active(f), versions: versions() })
        .toEqual({ denied: true, active: before, versions: prior });
      expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
      expect(f.repo.jobs.getJobStatus(job)).not.toBe("succeeded");
      expect(String(failure)).toContain(denial);
    } finally {
      coverage.mockRestore();
    }
  }, 15000);
}
