import {
  forIdleTorrentUseRevision, forMovieAdmission, forPrepareBookDownload, forRegistration,
} from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { drive, fulfill, prepared, type RejectedRelease } from "@podible/engine/acquisition";
import { lstat, mkdir, mkdtemp, realpath, rm, unlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { inspectMetainfo } from "../../src/media/metainfo";
import { downloadObservation } from "../../src/media/download-observation";
import { captureReuseFile, captureReuseRoot } from "../../src/media/reuse-layout";
import { registerLibraryDownload, commitRegistration } from "../../src/media/transfer-manager";
import { registerGroup } from "../../src/worker/download-plan";
import { idleTorrentUseRevision } from "../../src/media/torrent-retirement-admission";
import { withExecutionEffects } from "../../src/runtime/execution-effects";
import { pauseIfUnneeded, recheckDownload, resumeDownload } from "../../src/media/transfer-controls";
import { TorrentNotFoundError, type TorrentSnapshot } from "../../src/media/torrent-client";
import { testStores } from "../fixtures/stores";
import { attachDownload } from "../../src/worker/attach-download";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { prepareBookDownload } from "../../src/media/book-torrents";
import { threeVolumes } from "../fixtures/three-volumes";

async function fixture() {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "transfer-manager-")));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "fixture", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, repo.settings.ensureSettings().movies.qualityPolicy);
  const { acquisition } = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial");
  const { services, stats, addOffer } = createFixtureMovieServices(root);
  const offer = addOffer("test", 1920);
  const metainfo = await services.fetchMetainfo(offer);
  const layout = { rootId: "movies", owner: "Podible Movies", contentRoot: path.join(root, "objects"),
    downloadRoot: path.join(root, "downloads") };
  await mkdir(layout.contentRoot);
  const input: Parameters<typeof registerLibraryDownload>[1] = {
    client: services.client, records: repo.movies, layout,
    acquisitionId: acquisition.id, offerKey: offer.key,
    intent: { location: { rootId: "movies", relativePath: "one" } },
    metainfo, metadata: inspectMetainfo(metainfo), currentMetainfo: () => metainfo,
    assertActive() {}, blocked: () => false, async checkStorage() {}, recordPick() {},
  };
  return { repo, input, stats, request, async [Symbol.asyncDispose]() {
    db.close();
    await rm(root, { recursive: true, force: true });
  } };
}

test("book dispatch restores a submitted prefix and reconciles a lost second add before the third", async () => {
  using f = threeVolumes();
  const calls:string[] = [], bound:string[] = [];
  f.client.beforeAdd = hash => {
    calls.push(hash);
    if (hash === f.hashes[1]) f.client.failAddReplyOnce = true;
  };
  const submit = () => registerGroup(forRegistration(f.repo),{
    parts:f.parts, prefix:bound.slice(),
    reservation:{
      read:() => ({owner:1,slots:f.hashes.map((offer,i) => ({
        offer,writer:bound[i] ? 1 : null,release:bound[i] ?? null,
        transfer:bound[i] ? f.repo.bookTorrents.get(bound[i]!)!.transferId : null,
      }))}),
      receipt:(_,release:string) => ({writer:1,release,transfer:f.repo.bookTorrents.get(release)!.transferId}),
    },
    prepare:part => prepareBookDownload(forPrepareBookDownload(f.repo),f.settings,f.book.id,
      {bytes:part.torrentBytes,metadata:inspectMetainfo(part.torrentBytes)},
      {bookTorrentClient:f.client},binding => {
        expect(f.db.inTransaction).toBe(true);
        bound.push(binding.info_hash);
        return binding.info_hash;
      },"ebook"),
    rejected:() => false,
    complete({results,assertAssigned}) { assertAssigned(); return results; },
  });
  await expect(submit()).rejects.toThrow("Lost add acknowledgment");
  expect(calls).toEqual(f.hashes.slice(0,2));
  expect(bound).toEqual(f.hashes.slice(0,1));
  f.reopen();
  expect(await submit()).toEqual(f.hashes);
  expect(await submit()).toEqual(f.hashes);
  expect(calls).toEqual(f.hashes);
  expect(bound).toEqual(f.hashes);
});

test.each(["before","storage","binding"])("a changed group at %s stops a resumed download", async when => {
  await using f = await fixture();
  const first = {writer:1,offer:"a",release:"first",transfer:"original"};
  let version = "original", picks = 0;
  const change = (phase:string) => { if (phase === when) version = "replacement"; };
  const prepared:string[] = [];
  await expect(registerGroup<string,typeof first,never>(forRegistration(f.repo),{
    parts:["a","b","c"],prefix:[first],
    before(part) { if (part === "b") change("before"); },
    reservation:{
      read:() => ({owner:1,version,slots:[first,...["b","c"].map(offer =>
        ({offer,writer:null,release:null,transfer:null}))]}),
      receipt:(_,result) => result,
    },
    prepare(part) {
      prepared.push(part);
      return {
        ...f.input,
        async checkStorage() { change("storage"); },
        records:{
          torrent:(id,hash) => f.input.records.torrent(id,hash),
          bindDownload(...args) {
            const id = f.input.records.bindDownload(...args);
            change("binding");
            return id;
          },
        },
        recordPick() {
          picks++;
          return {writer:1,offer:part,release:"second",transfer:"second"};
        },
        reject() { throw Error("Unexpected rejection"); },
      };
    },
    rejected:() => false,
    complete({assertAssigned}) { assertAssigned(); throw Error("Unexpected registration"); },
  })).rejects.toThrow("Ordered choice changed");
  expect(prepared).toEqual(when === "before" ? [] : ["b"]);
  expect(f.stats.snatches).toBe(when === "binding" ? 1 : 0);
  expect(picks).toBe(0);
  expect(f.input.records.torrent(f.input.client.id,f.input.metadata.infoHash)).toBeNull();
});

test("concurrent registrations resolve a stale location inside the lock and share one transfer", async () => {
  await using f = await fixture();
  const a = registerLibraryDownload(forRegistration(f.repo), f.input);
  const b = registerLibraryDownload(forRegistration(f.repo), { ...f.input, intent: { location: { rootId: "movies", relativePath: "two" } } });
  expect(await a).toMatchObject({ location: f.input.intent.location, existingId: null });
  const existing = f.repo.movies.torrent(f.input.client.id, f.input.metadata.infoHash)!;
  expect(await b).toMatchObject({ location: f.input.intent.location, existingId: existing.id });
  expect(f.stats.snatches).toBe(1);
  await expect(registerLibraryDownload(forRegistration(f.repo), { ...f.input, layout: { ...f.input.layout, owner: "Other" } }))
    .rejects.toThrow("ownership conflicts");
});

test("an eligible prefill rejoin restores its existing assignment without another client or binding write", async () => {
  await using f = await fixture();
  const {acquisitionId} = f.input;
  await registerLibraryDownload(forRegistration(f.repo),f.input);
  const linked = () => f.repo.movies.downloads(f.request.targetId,acquisitionId);
  const [row] = linked();
  const result = await registerGroup(forRegistration(f.repo),attachDownload(offer=>f.repo.releaseHealth.isOfferBlocked(offer),{
    ...f.input,linked,attempt:0,
    records:{
      torrent:f.repo.movies.torrent.bind(f.repo.movies),
      observeDownload:f.repo.movies.observeDownload.bind(f.repo.movies),
      canInterruptDownload:f.repo.movies.canInterruptDownload.bind(f.repo.movies),
      bindDownload() { throw Error("Unexpected binding write"); },
    },
    requireReuse:{
      eligible:()=>true,mayRejoin:id=>id===row!.id,assertActive(){},
      async plan() { throw Error("Unexpected prefill"); },
    },
  },(binding,restored) => {
    expect(restored).toBe(true);
    return binding;
  }));
  expect(result).toMatchObject({control:{downloadId:row!.id}});
  expect(f.stats.snatches).toBe(1);
});

test("joining a paused transfer only reads the client and refuses a changed binding", async () => {
  await using f = await fixture();
  const { client, intent } = f.input;
  await registerLibraryDownload(forRegistration(f.repo), f.input);
  let adds = 0, reads = 0, moved = false, picked = 0;
  const join = () => registerLibraryDownload(forRegistration(f.repo), {
    ...f.input,
    recordPick() { picked++; },
    client: {
      ...client,
      async inspect(ref) {
        reads++;
        const seen = await client.inspect(ref);
        expect(seen.state).toBe("inactive");
        return moved ? {...seen,location:{...intent.location,relativePath:"moved"}} : seen;
      },
      async ensureAdded() { adds++; throw new Error("Unexpected add"); },
    },
  });
  expect(await join()).toMatchObject({ location:intent.location });
  moved = true;
  await expect(join()).rejects.toThrow("changed identity or layout");
  expect({adds,reads,picked}).toEqual({adds:0,reads:2,picked:1});
});

test("a failed pick rolls back the binding; replay adopts the client's existing transfer", async () => {
  await using f = await fixture();
  const { client, metadata } = f.input;
  await expect(registerLibraryDownload(forRegistration(f.repo), { ...f.input, recordPick() { throw new Error("pick failed"); } }))
    .rejects.toThrow("pick failed");
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).toBeNull();
  await registerLibraryDownload(forRegistration(f.repo), f.input);
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).not.toBeNull();
  expect(f.stats.snatches).toBe(1);
});

test("an eligible pinned retry binds a lost add reply without a second add, but not on conflict", async () => {
  await using f = await fixture();
  const { client: base, metadata, intent } = f.input;
  const id = "transmission:" + crypto.randomUUID();
  const scope = { jobId: 1, runId: crypto.randomUUID(), stepName: "add", signal: new AbortController().signal };
  const pinned = intent.location;
  let adds = 0;
  const client = { ...base, id, async ensureAdded(input: Parameters<typeof base.ensureAdded>[0]): Promise<never> {
    adds++;
    await base.ensureAdded(input);
    throw new Error("Lost reply");
  } };
  const add = (options: Partial<typeof f.input>) => withExecutionEffects(scope, () =>
    registerLibraryDownload(forRegistration(f.repo), { ...f.input, client, ...options }));
  const idle = () => idleTorrentUseRevision(forIdleTorrentUseRevision(f.repo), { clientId: id, infoHash: metadata.infoHash });
  await expect(add({})).rejects.toThrow("Lost reply");
  expect(f.stats.snatches).toBe(1);
  const moved = { ...client, async inspect(ref: Parameters<typeof base.inspect>[0]) {
    return { ...await base.inspect(ref), location: { ...pinned, relativePath: "elsewhere" } };
  } };
  await expect(add({ pinned, client: moved })).rejects.toThrow("changed identity or layout");
  expect(idle()).toBeNull();
  expect(f.repo.movies.torrent(id, metadata.infoHash)).toBeNull();

  const ref = { clientId: id, nativeId: metadata.infoHash };
  const picks: number[] = [];
  const result = await add({ pinned, recordPick(_, __, downloadId) { picks.push(downloadId); },
    client: { ...client, async inspect(expected, files) {
      expect(expected).toEqual(ref);
      expect(files).toEqual(metadata.files);
      return base.inspect(expected);
    } },
  });
  expect(result).toEqual({ ref, location: pinned, existingId: null, reconciliation: "bound" });
  expect(picks).toEqual([f.repo.movies.torrent(id, metadata.infoHash)!.id]);
  expect(idle()).not.toBeNull();
  expect(adds).toBe(1);
});

test.each(["accepted", "absent"])("a promotion losing eligibility during inspection settles its %s add without new writes", async outcome => {
  await using f = await fixture();
  const { client: base, metadata, intent, layout } = f.input;
  const file = metadata.files[0]!;
  const sourcePath = path.join(layout.contentRoot, "original.mkv");
  const markerName = ".podible-content.json";
  await writeFile(path.join(layout.contentRoot, markerName), JSON.stringify({ id: crypto.randomUUID() }));
  await writeFile(sourcePath, Buffer.alloc(file.size));
  const root = await captureReuseRoot({ rootPath: layout.contentRoot, markerName });
  const source = await captureReuseFile({ root, sourceId: "original", sourcePath });
  const id = "transmission:" + crypto.randomUUID();
  const scope = { jobId: 1, runId: crypto.randomUUID(), stepName: "add", signal: new AbortController().signal };
  const users = () => f.repo.registrations.state({ clientId: id, infoHash: metadata.infoHash }).users.length;
  let eligible = true, active = true, loseLease = false;
  let adds = 0, plans = 0, picks = 0;
  const register = (retry = false) => withExecutionEffects(scope, () => registerLibraryDownload(forRegistration(f.repo), {
    ...f.input, intent: { ...intent, canonicalDownload: true }, pinned: retry ? intent.location : undefined,
    assertActive() { if (!active) throw new Error("Lost lease"); },
    recordPick() { picks++; },
    requireReuse: {
      eligible: () => eligible, mayRejoin: () => false,
      assertActive() { if (!eligible) throw new Error("Unexpected prefill"); },
      async plan() { plans++; return new Map([[file.path, source]]); },
    },
    client: { ...base, id,
      async ensureAdded(input): Promise<never> {
        adds++;
        if (outcome === "accepted") await base.ensureAdded(input);
        throw new Error("Lost reply");
      },
      async inspect(ref) {
        const seen = outcome === "accepted" && await base.inspect(ref);
        eligible = false;
        active = !loseLease;
        if (!seen) throw new TorrentNotFoundError();
        return seen;
      },
    },
  }));
  await expect(register()).rejects.toThrow("Lost reply");
  const view = path.join(layout.downloadRoot, intent.location.relativePath, file.path);
  await unlink(view);
  loseLease = true;
  await expect(register(true)).rejects.toThrow("Lost lease");
  expect(users()).toBe(1);
  expect(f.repo.movies.torrent(id, metadata.infoHash)).toBeNull();

  active = eligible = true;
  loseLease = false;
  expect(await register(true)).toEqual({ skipped: true, reconciliation: outcome === "accepted" ? "bound" : "absent" });
  expect(users()).toBe(0);
  expect(Boolean(f.repo.movies.torrent(id, metadata.infoHash))).toBe(outcome === "accepted");
  expect({ adds, plans, picks }).toEqual({ adds: 1, plans: 1, picks: outcome === "accepted" ? 1 : 0 });
  await expect(lstat(view)).rejects.toMatchObject({ code: "ENOENT" });
});

test("an eligible pinned retry adds only after definitive absence", async () => {
  await using f = await fixture();
  const { client: base, intent } = f.input;
  const calls: string[] = [];
  const client = { ...base, async ensureAdded(input: Parameters<typeof base.ensureAdded>[0]) {
    calls.push("add");
    if (calls.length === 1) throw new Error("Interrupted before acceptance");
    return base.ensureAdded(input);
  }, async inspect(): Promise<never> {
    calls.push("inspect");
    throw new TorrentNotFoundError();
  } };
  await expect(registerLibraryDownload(forRegistration(f.repo), { ...f.input, client })).rejects.toThrow("Interrupted");
  expect(await registerLibraryDownload(forRegistration(f.repo), { ...f.input, client, pinned: intent.location }))
    .toMatchObject({ location: intent.location, reconciliation: "bound" });
  expect(calls).toEqual(["add", "inspect", "add"]);
  expect(f.stats.snatches).toBe(1);
});

test("a blocked add can reconcile a lost reply but cannot register, move or start a torrent", async () => {
  await using f = await fixture();
  const { client:base, metadata, intent } = f.input;
  const id = "transmission:" + crypto.randomUUID();
  const client = { ...base,id,async ensureAdded(input: Parameters<typeof base.ensureAdded>[0]) {
    return { ...await base.ensureAdded(input),clientId:id };
  }};
  const scope = { jobId:1,runId:crypto.randomUUID(),stepName:"add",signal:new AbortController().signal };
  const add = (options: Partial<typeof f.input>) => withExecutionEffects(scope,() =>
    registerLibraryDownload(forRegistration(f.repo),{...f.input,client,...options}));
  const idle = () => idleTorrentUseRevision(forIdleTorrentUseRevision(f.repo),{clientId:id,infoHash:metadata.infoHash});
  const blocked = () => true;
  const pinned = intent.location;
  const noAdd = { ...client, async ensureAdded(): Promise<never> { throw new Error("Unexpected add"); } };
  expect(await add({client:noAdd,blocked})).toEqual({blocked:true});
  await expect(add({recordPick() { throw new Error("Interrupted"); }}))
    .rejects.toThrow("Interrupted");
  expect(idle()).toBeNull();
  const moved = { ...noAdd, async inspect(ref: Parameters<typeof client.inspect>[0]) {
    return { ...await client.inspect(ref),location:{...pinned,relativePath:"elsewhere"} };
  }};
  await expect(add({blocked,pinned,client:moved}))
    .rejects.toThrow("changed identity or layout");
  const offline = { ...noAdd, async inspect(): Promise<never> { throw new Error("Offline"); } };
  await expect(add({ blocked, pinned, client: offline })).rejects.toThrow("Offline");
  const unknown = { ...noAdd, async inspect() { return JSON.parse("null"); } };
  await expect(add({ blocked, pinned, client: unknown })).rejects.toThrow("Unconfirmed torrent observation");
  expect(idle()).toBeNull();
  expect(f.repo.movies.torrent(client.id,metadata.infoHash)).toBeNull();
  expect(await add({blocked,pinned,client:noAdd})).toEqual({blocked:true, reconciliation:"bound"});
  expect(idle()).not.toBeNull();
  expect(f.repo.movies.torrent(client.id,metadata.infoHash)).not.toBeNull();
  expect(f.stats.snatches).toBe(1);
});

test.each(["blocked","no space"])("a pinned add settles after a definitive not-found: %s", async reason => {
  await using f = await fixture();
  const { intent, metadata } = f.input;
  const client = { ...f.input.client, id:"transmission:" + crypto.randomUUID(),
    async ensureAdded(): Promise<never> { throw new Error("Lost reply"); },
    async inspect(): Promise<never> { throw new TorrentNotFoundError(); },
  };
  const scope = { jobId:1,runId:crypto.randomUUID(),stepName:"add",signal:new AbortController().signal };
  const idle = () => idleTorrentUseRevision(forIdleTorrentUseRevision(f.repo),{clientId:client.id,infoHash:metadata.infoHash});
  const add = (options: Partial<typeof f.input>) => withExecutionEffects(scope, () =>
    registerLibraryDownload(forRegistration(f.repo), { ...f.input, client, ...options }));
  await expect(add({})).rejects.toThrow("Lost reply");
  expect(idle()).toBeNull();
  const result = await add({
    pinned: intent.location, blocked: () => reason === "blocked",
    metadata: { ...metadata,files: metadata.files.map(file => ({ ...file,size:Number.MAX_SAFE_INTEGER })) },
    recordPick() { throw new Error("Unexpected pick"); },
  });
  if (reason === "blocked") expect(result).toEqual({ blocked: true, reconciliation: "absent" });
  else expect(result).toMatchObject({ noSpace: expect.any(String), reconciliation: "absent" });
  expect(idle()).not.toBeNull();
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).toBeNull();
});

test.each(["reuse", "capacity"] as const)("a pinned %s refusal reconciles fresh client evidence on every retry", async reason => {
  await using f = await fixture();
  const { metadata, offerKey, acquisitionId } = f.input;
  const source = { key: offerKey, infoHash: metadata.infoHash };
  const scope = { jobId: 1, runId: crypto.randomUUID(), stepName: "add", signal: new AbortController().signal };
  let adds = 0, checks = 0;
  const client = { ...f.input.client, id: "transmission:" + crypto.randomUUID(),
    async ensureAdded(): Promise<never> { adds++; throw new Error("Interrupted add"); },
    async inspect(): Promise<never> { checks++; throw new TorrentNotFoundError(); },
  };
  const attach = (retry: boolean) => registerGroup(forRegistration(f.repo),attachDownload(offer=>f.repo.releaseHealth.isOfferBlocked(offer), {
    ...f.input, records: f.repo.movies, client, attempt: 0,
    linked: () => f.repo.movies.downloads(f.request.targetId,acquisitionId),
    pinned: retry ? { rootId: f.input.layout.rootId, relativePath: `acquisition-${acquisitionId}-0` } : undefined,
    metadata: retry && reason === "capacity" ? { ...metadata,
      files: metadata.files.map(file => ({ ...file, size: Number.MAX_SAFE_INTEGER })) } : metadata,
    requireReuse: retry && reason === "reuse" ? {
      eligible: () => false, mayRejoin: () => false, assertActive() {}, plan: async () => null,
    } : undefined,
  },binding => binding));
  await expect(withExecutionEffects(scope, () => attach(false))).rejects.toThrow("Interrupted add");
  const rejected: RejectedRelease[] = [];
  const unexpected = async (): Promise<never> => { throw new Error("Unexpected transfer"); };
  const retry = (pending = source) => withExecutionEffects(scope, () => drive(fulfill(prepared({
    discovery:{attempt:position=>position},select:unexpected,
    admission:{transaction:write=>f.repo.jobs.transaction(write),blocked:()=>false},
    checkpoints:{registration:{...pending,position:0,read:()=>true}},
    items: ["item"], assertActive() {}, attach, download: unexpected, inspect: unexpected, claim: unexpected, publish: unexpected,
    recovery: { substitution: "fixed", transaction: decide => decide(), record(rejection,action) { rejected.push(rejection); return action; } },
  }))));
  expect(await retry()).toBe("done");
  expect(await retry()).toBe("done");
  expect(rejected).toHaveLength(2);
  for (const rejection of rejected) {
    expect(rejection).toMatchObject({ reason, key: offerKey, hash: metadata.infoHash, reconciliation: "absent" });
    if (reason === "capacity") expect(rejection.detail).toContain("disk space");
  }
  for (const pending of [{ ...source, key: "other" }, { ...source, infoHash: "f".repeat(40) }])
    await expect(retry(pending)).rejects.toThrow("Cannot reconcile pending registration");
  expect(rejected).toHaveLength(2);
  expect([adds, checks]).toEqual([1, 4]);
  expect(f.repo.registrations.state({ clientId: client.id, infoHash: metadata.infoHash }).users).toHaveLength(0);
});

test("a client identity mismatch cannot bind or record a pick", async () => {
  await using f = await fixture();
  let picked = false;
  const client = { ...f.input.client, ensureAdded: async () => ({ clientId: f.input.client.id, nativeId: "a".repeat(40) }) };
  await expect(registerLibraryDownload(forRegistration(f.repo), { ...f.input, client, recordPick() { picked = true; } }))
    .rejects.toThrow("another torrent identity");
  expect(picked).toBe(false);
  expect(f.repo.movies.torrent(client.id, "a".repeat(40))).toBeNull();
});

test("an upgrade requiring local reuse never falls back to a full download", async () => {
  await using f = await fixture();
  const result = await registerLibraryDownload(forRegistration(f.repo), {
    ...f.input, intent: { ...f.input.intent, canonicalDownload: true },
    requireReuse: { eligible: () => true, mayRejoin: () => false, assertActive() {}, plan: async () => null },
  });
  expect(result).toEqual({ skipped: true });
  expect(f.stats.snatches).toBe(0);
});

test("seed-only mode reaches the client and changed metainfo is rejected before add", async () => {
  await using f = await fixture();
  const { client, metadata, metainfo, intent } = f.input;
  const modes: (boolean | undefined)[] = [];
  const recorder = { id: client.id, ensureAdded: async (input: Parameters<typeof client.ensureAdded>[0]) => {
    modes.push(input.seedOnly);
    return client.ensureAdded(input);
  } };
  const send = (nativeId:string) => commitRegistration(forRegistration(f.repo),{
    mode:"seed-only", client:recorder, location:intent.location, metainfo:()=>metainfo,
    identity:{clientId:client.id,nativeId}, operationId:crypto.randomUUID(), prior:"fresh", assertActive(){}, bind(){},
  });
  const wrong = "b".repeat(40);
  await expect(send(wrong)).rejects.toThrow("changed identity");
  expect(f.repo.registrations.state({clientId:client.id,infoHash:wrong}).users).toEqual([]);
  await send(metadata.infoHash);
  expect(modes).toEqual([true]);
});

test("only the transfer manager may issue a torrent add in application code", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  const callers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (/\.ensureAdded\s*\(/.test(await Bun.file(path.join(src, file)).text())) callers.push(file);
  }
  expect(callers).toEqual(["media/transfer-manager.ts"]);
});

test("application workflows cannot bypass transfer controls", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  // Offline migration and repair require exclusive maintenance access.
  const specialized = new Map([
    ["media/torrent-resume-repair.ts", ["quiesce", "recheck", "resume"]],
    ["media/canonical-download.ts", ["sealDownload"]],
  ]);
  const bypasses: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (["media/transfer-controls.ts", "media/transmission-client.ts", "media/rtorrent-client.ts"].includes(file)) continue;
    const source = await Bun.file(path.join(src, file)).text();
    for (const [, method] of source.matchAll(/\.(resume|resumeWhenStable|resumeSeedOnly|quiesce|recheck|removeRecord|forgetSeedOnlyIntent|sealDownload)(?:!|\?\.)?\s*\(/g))
      if (!specialized.get(file)?.includes(method!)) bypasses.push(file + ":" + method);
  }
  expect(bypasses).toEqual([]);
});

test("a late join, resumed progress or loss of ownership revokes a stale pause", async () => {
  await using f = await fixture();
  const result = await registerLibraryDownload(forRegistration(f.repo), f.input);
  if (!("ref" in result)) throw new Error("Missing fixture transfer");
  const { ref, location } = result;
  const downloadId = f.repo.movies.torrent(ref.clientId, ref.nativeId)!.id;
  const observed: TorrentSnapshot = { ref, location, state: "downloading", complete: false, bytesDone: 10,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let fresh = observed, joined = false, joinDuringRead = false, pauses = 0, rechecks = 0;
  let joinAtDispatch = false, latest = observed;
  const client = { id: ref.clientId, async inspect() { joined ||= joinDuringRead; return fresh; },
    async quiesce(_ref:typeof ref, guard?:(snapshot:TorrentSnapshot)=>void) {
      joined ||= joinAtDispatch;
      guard!(latest);
      pauses++;
    }, async recheck() { rechecks++; } };
  const claim = { ref, location, downloadId, owner: f.input.layout.owner, acquisitionId: f.input.acquisitionId,
    assertActive() {}, records: { torrent: f.repo.movies.torrent.bind(f.repo.movies),
      canInterruptDownload: () => !joined } };
  const pause = () => pauseIfUnneeded(client, { ...claim, observed });
  joinDuringRead = true;
  await pause();
  await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
  expect(rechecks).toBe(0);
  joined = joinDuringRead = false;
  for (const change of [{ complete: true }, { state: "checking" as const }, { seedOnly: true },
    { bytesDone: 11 }, { downloadBytesPerSecond: 2 }]) {
    fresh = { ...observed, ...change };
    await pause();
  }
  fresh = { ...observed, location: { ...location, relativePath: "elsewhere" } };
  await expect(pause()).rejects.toThrow("changed identity or layout");
  fresh = observed;
  await pauseIfUnneeded(client, { ...claim, owner: "Other", observed });
  for (const change of [{bytesDone:11},{downloadBytesPerSecond:2},{registrationDigest:"replacement"}]) {
    latest = {...observed,...change};
    await pause();
  }
  latest = observed;
  joinAtDispatch = true;
  await pause();
  expect(pauses).toBe(0);
  joined = joinAtDispatch = false;
  await pause();
  expect(pauses).toBe(1);
});

test("a replayed resume reads current state and cannot start a seed-only or damaged download", async () => {
  const ref = { clientId: "fixture", nativeId: "a".repeat(40) };
  const location = { rootId: "books", relativePath: ref.nativeId };
  const binding = { ref, location, assertActive() {} };
  const inactive: TorrentSnapshot = { ref, location, state: "inactive", complete: false, bytesDone: 0,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let current = inactive;
  const calls: string[] = [];
  const client = { id: ref.clientId, async inspect() { return current; },
    async resume() { calls.push("start"); }, async resumeWhenStable() { calls.push("defer"); } };
  const watch = downloadObservation([{client,...binding}]);
  current = {...inactive,registrationDigest:"original"};
  watch.record((await watch.read())[0]!,0);
  current = {...inactive,registrationDigest:"replacement"};
  await expect(watch.resume(0)).rejects.toThrow("Registration changed");
  expect(calls).toEqual([]);
  for (const change of [{ complete: true }, { seedOnly: true }, { integrityError: "piece-mismatch" as const },
    { errorKind: "storage" as const }, { state: "downloading" as const }]) {
    current = { ...inactive, ...change };
    await resumeDownload(client, binding);
  }
  expect(calls).toEqual([]);
  current = { ...inactive, state: "checking" };
  await resumeDownload(client, binding);
  current = inactive;
  await resumeDownload(client, binding);
  expect(calls).toEqual(["defer", "start"]);
});
