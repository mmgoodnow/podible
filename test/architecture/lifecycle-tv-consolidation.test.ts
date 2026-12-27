import { expect, spyOn, test } from "bun:test";
import { copyFile, readFile, realpath, stat, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { LifecycleStore } from "@podible/lifecycle/store";
import { fixture } from "../fixtures/pressure";
import { bindSchedule } from "../../src/worker";
import { scheduleTick } from "../../src/application/periodic";
import { serviceKinds, type ServiceKind } from "../../src/service-operations";
import { calls, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

const episodes = ["S01E01", "S01E02", "S01E03"];
const singles: Offering[] = episodes.map(code => ({
  title: "A Work " + code + " 1080p", media: "tv", file: "original-" + code + ".mkv", path: "A Work " + code + " 1080p.mkv",
}));
function pack(title: string, order = [2, 0, 1]): Offering {
  return { title, media: "tv", file: "", path: title, visible: false,
    members: order.map(i => title.includes("720p")
      ? {path: singles[i]!.path.replace("1080p","720p"), file: "small.mkv"}
      : {path: singles[i]!.path, file: singles[i]!.file}) };
}

function remux(root: string, title: string, file: string, input = "video.mkv") {
  const result = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin", "-i", join(root, input),
    "-c", "copy", "-metadata", "title=" + title, join(root, file)]);
  if (result.exitCode !== 0) throw Error(result.stderr.toString());
}

type Copy = { item: string; version: string; owner: string; transfer: string; hash: string; path: string };
async function season(f: Awaited<ReturnType<typeof fixture>>, name: string,
  finale: "available" | "missing" | "future" = "available", startAt720p = false) {
  const { db, root, settings, repo } = f;
  const app = await scenario(f, name);
  // The episode bytes are different, and each one must end up at its own
  // exact Plex path even when the torrent lists its members out of order.
  for (const episode of singles) remux(root,episode.title,episode.file);
  const originals = startAt720p ? singles.map(row => {
    const title = row.title.replace("1080p", "720p"), file = "small-" + row.file;
    remux(root, title, file, "small.mkv");
    return { ...row, title, file, path: title + ".mkv" };
  }) : singles;
  for (const [i,episode] of originals.entries())
    await copyFile(join(root,episode.file),join(root,episodes[i]+".mkv"));
  if (finale === "future") {
    const entry = app.tv.entry();
    entry.episodes.find(ep => ep.numbering.some(n=>n.episode===3))!.airDate = "2999-01-01";
    app.tv.setEntry(entry);
  }
  const offered = finale === "available" ? [originals[1]!,originals[2]!,originals[0]!] : [originals[1]!,originals[0]!];
  await app.present(offered);
  const { request } = await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  const items = repo.tv.requestedEpisodeIds(request.requestId).map(id => "tv:" + request.targetId + ":" + id);
  expect(items).toHaveLength(3);
  const active = () => db.query<Copy, []>(`
    SELECT p.item_id AS item, p.version_id AS version, p.publisher_id AS owner, o.transfer_id AS transfer,
      t.native_id AS hash, f.path AS path
    FROM lifecycle_publications p
    JOIN lifecycle_file_sources s USING(item_id,version_id)
    JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id JOIN lifecycle_files f ON f.id=s.file_id
    WHERE p.status='active' ORDER BY p.item_id`).all();
  const { managedRoot, plexViewPath } = settings.tv;
  const object = (copy: Copy) => join(managedRoot, "objects", copy.path);
  const plex = () => calls(root).filter(c => c.kind === "plex").map(c => c.subject);
  const assertPlayback = async (copies: Copy[], files = originals.map(o=>o.file)) => {
    const view = await app.rpc("tv.myRequest", { requestId: request.requestId });
    expect(view.request.availableEpisodes).toBe(copies.length);
    expect(active()).toEqual(copies);
    expect(copies.map(row => row.item)).toEqual(items.slice(0,copies.length));
    for (const [index, copy] of copies.entries()) {
      const verified = plex().filter(path => path.includes(" - " + episodes[index] + " - "));
      const paths = await Promise.all(verified.map(async path => {
        const local = join(managedRoot, "views/plex/tv", relative(plexViewPath, path));
        return realpath(local).catch(() => null);
      }));
      expect(paths).toContain(object(copy));
      expect((await readFile(object(copy))).equals(await readFile(join(root, files[index]!)))).toBe(true);
    }
    expect(app.notices()).toBe(1);
  };
  await app.run();
  const before = active();
  expect(before.map(row => row.hash)).toEqual(originals.slice(0,offered.length).map(row => sourceRow(root, row).infoHash!));
  expect(new Set(before.map(row => row.transfer)).size).toBe(offered.length);
  expect(app.count("accepted")).toBe(offered.length);
  await assertPlayback(before);
  const metadata = app.count("file-list");
  const offers = [...offered];
  const poll = async (row: Offering, provider: string, mode = "finish") => {
    const searches = app.count("search");
    offers.push(row);
    await app.present(offers.map(o => ({ ...o, visible: false })));
    await presentFeed(root, "tv", [row], provider);
    const pages = app.count("rss-page");
    await app.rpc("indexerFeeds.sync", {});
    await app.run(mode);
    expect(app.count("rss-page")).toBe(pages + 1);
    expect(app.count("search")).toBe(searches);
  };
  return { app, active, before, object, metadata, plex, poll, assertPlayback, request, items };
}

test("RSS consolidates three 1080p episode transfers into one verified season pack without churn", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, active, before, object, metadata, plex, poll, assertPlayback } = await season(f, "tv-consolidation");
  const complete = pack("A Work S01 1080p");
  const hash = sourceRow(f.root, complete).infoHash!;
  const priorChecks = plex().length;
  await poll(complete, "Season", "crash");
  expect(app.count("accepted")).toBe(4);
  await assertPlayback(before);
  await app.run("hold-verification");
  expect(app.count("checking")).toBeGreaterThan(0);
  expect(app.count("seed-start")).toBe(0);
  await assertPlayback(before);
  expect(await worker(f.root, "finish", Date.now() + 120_000)).toBeNull();
  const after = active();
  const checks = calls(f.root).filter(call => call.kind === "prefill").map(call => JSON.parse(call.subject));
  expect(checks).toEqual([{hash,bytes:sourceRow(f.root, complete).sizeBytes,downloaded:0,verified:true,
    layout:expect.arrayContaining(complete.members!.map(member => expect.stringContaining(join(complete.path, member.path))))}]);
  expect(calls(f.root).filter(c => c.kind === "seed-start").map(c => c.subject)).toEqual([hash]);
  const identity = async (file: string) => {
    const { dev, ino } = await stat(file, { bigint: true });
    return dev + ":" + ino;
  };
  const shared = new Set(await Promise.all(before.map(copy => identity(object(copy)))));
  for (const path of checks[0].layout) expect(shared.has(await identity(path))).toBe(false);
  expect(after.map(row => row.hash)).toEqual([hash, hash, hash]);
  expect(new Set(after.map(row => row.transfer)).size).toBe(1);
  expect(new Set(after.map(row => row.owner)).size).toBe(1);
  expect(plex().length).toBe(priorChecks + 3);
  await assertPlayback(after);
  for (const [i, copy] of before.entries()) {
    expect(after[i]!.version).not.toBe(copy.version);
    expect((await readFile(object(copy))).equals(await readFile(join(f.root, singles[i]!.file)))).toBe(true);
  }
  await poll(pack("A Work S01E01-E03 1080p", [0, 1, 2]), "Another");
  await assertPlayback(after);
  expect(app.count("accepted")).toBe(4);
  expect(app.count("add-request")).toBe(4);
  expect(app.count("file-list")).toBe(metadata + 1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ before, after });
}, 45_000);

for (const sameSize of [false,true]) test(
  `A complete equal-quality pack with ${sameSize ? "different bytes of the same size" : "different file sizes"} replaces singles in one fresh download`, async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const {app,active,before,object,metadata,poll,assertPlayback} = await season(f,"tv-pack-download-"+(sameSize?"pieces":"sizes"));
  const packFiles = singles.map((o,i) => {
    const file = "new-"+i+".mkv";
    remux(f.root,o.title.replace("A Work","B Work")+(sameSize?"":" complete season"),file);
    return file;
  });
  const complete = pack("A Work S01 1080p");
  for (const member of complete.members!) {
    const index = singles.findIndex(o => o.path === member.path);
    const original = await readFile(join(f.root,member.file));
    member.file = packFiles[index]!;
    const replacement = await readFile(join(f.root,member.file));
    expect(original.length === replacement.length).toBe(sameSize);
    expect(original.equals(replacement)).toBe(false);
  }
  const hash = sourceRow(f.root,complete).infoHash!;
  const registration = (id:string) => readFile(join(f.root,id+".json"),"utf8");
  const seeding = await Promise.all(before.map(row=>registration(row.hash)));
  await poll(complete,"Complete","crash");
  expect(app.count("accepted")).toBe(4);
  expect(app.count("add-request")).toBe(4);
  expect(JSON.parse(await registration(hash)).seedOnly).toBeUndefined();
  await assertPlayback(before);
  // The independent Plex fixture verifies the exact expected bytes. Keep
  // the original torrent fixtures untouched for restart and seeding checks.
  for (const [i,file] of packFiles.entries()) await copyFile(join(f.root,file),join(f.root,episodes[i]+".mkv"));
  await app.run();
  const after = active();
  expect(new Set(after.map(row=>row.owner)).size).toBe(1);
  expect(after.map(row=>row.hash)).toEqual([hash,hash,hash]);
  expect(after.every((copy,i) => copy.version!==before[i]!.version)).toBe(true);
  await assertPlayback(after,packFiles);
  for (const [i,copy] of before.entries()) {
    expect(await registration(copy.hash)).toBe(seeding[i]!);
    expect(await readFile(object(copy))).toEqual(await readFile(join(f.root,singles[i]!.file)));
    expect((await stat(object(after[i]!))).ino).not.toBe((await stat(object(copy))).ino);
  }
  expect(app.sql("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").flat())
    .toEqual([...before.map(c=>c.hash),hash].sort());
  const access = app.sql(`SELECT json_extract(decision,'$.effects[0].action.access.kind')
    FROM lifecycle_engine_events WHERE json_extract(decision,'$.effects[0].action.expected.revision')='${hash}'
    AND json_extract(decision,'$.effects[0].action.kind')='add' ORDER BY turn`).flat();
  expect(access).toEqual(sameSize ? ["read-only","isolated-writes"] : ["isolated-writes"]);
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("prefill")).toBe(0);
  await poll(pack("A Work S01E01-E03 1080p", [0, 1, 2]),"Another");
  await assertPlayback(after,packFiles);
  expect(app.count("add-request")).toBe(4);
  expect(app.count("file-list")).toBe(metadata+1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,after,access});
}, 45_000);

for (const higher of [false, true]) test(higher ?
  "A higher-quality pack upgrades existing episodes and fills the missing finale in one add" :
  "A complete pack fills a missing finale and consolidates earlier episodes in one add", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, active, before, poll, assertPlayback } = await season(f, higher ? "tv-pack-upgrade-finale" : "tv-pack-finale", "future", higher);
  expect(before).toHaveLength(2);
  const entry = app.tv.entry();
  entry.episodes.find(ep => ep.numbering.some(n=>n.episode===3))!.airDate = "2020-01-03";
  await writeFile(join(f.root,"tv-catalog.json"), JSON.stringify(entry));
  const next = new Map<ServiceKind,number>(serviceKinds.map(type => [type,Number.MAX_SAFE_INTEGER]));
  next.delete("tv_sync");
  scheduleTick(bindSchedule(f.db)(f.settings,false), next, Date.now());
  await app.run();
  await assertPlayback(before);
  const row = pack("A Work S01 1080p");
  const hash = sourceRow(f.root,row).infoHash!;
  if (higher) for (const [i, episode] of singles.entries())
    await copyFile(join(f.root,episode.file),join(f.root,episodes[i]+".mkv"));
  await poll(row,"Complete","crash");
  await assertPlayback(before);
  await app.run();
  const after = active();
  expect(after.map(o=>o.hash)).toEqual([hash,hash,hash]);
  await assertPlayback(after, singles.map(o => o.file));
  expect(app.count("accepted")).toBe(3);
  expect(app.count("add-request")).toBe(3);
  expect(app.count("prefill")).toBe(0);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,after});
},45_000);

test("Two available singles publish before an already aired finale and only the missing episode resumes through RSS", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected live network request"));
  const {app,active,before,items,poll,assertPlayback,plex} = await season(f,"tv-two-singles-handoff","missing");
  const scopes = () => app.sql(`SELECT acquisition_id, json_extract(facts,'$.catalog.items')
    FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL AND turn=0 ORDER BY acquisition_id`)
    .map(([owner,encoded]) => ({owner:String(owner),items:(JSON.parse(String(encoded)) as {id:string}[]).map(i=>i.id)}));
  const pending = () => app.sql(`SELECT i.item_id FROM lifecycle_acquisitions a
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id WHERE a.status='open' AND i.reserved=1`).flat();
  const initial = scopes();
  expect(initial.map(s=>s.items)).toEqual([items,[items[2]]]);
  expect(pending()).toEqual([items[2]]);
  expect(app.sql(`SELECT c.value ->> '$.acquisition.remainingItems'
    FROM lifecycle_engine_events e JOIN json_each(e.decision,'$.changes') c
    WHERE c.value ->> '$.kind'='set-acquisition' AND c.value ->> '$.acquisition.remainingItems' IS NOT NULL`))
    .toEqual([[JSON.stringify([items[2]])]]);
  expect(before.map(copy=>copy.owner)).toEqual([initial[0]!.owner,initial[0]!.owner]);
  expect(before[0]!.version).toBe(before[1]!.version);
  const store = new LifecycleStore(f.db);
  function proof(copies:Copy[]) {
    const files = store.reuseFiles(copies.map(c=>c.item));
    const sources = store.versionSources(copies[0]!.version,copies[0]!.owner);
    expect(sources).toHaveLength(copies.length);
    for (const copy of copies) {
      const selected = files.get(copy.item)!;
      expect(selected).toMatchObject([{path:copy.path}]);
      expect(sources.find(s=>s.source.transferId===copy.transfer))
        .toMatchObject({source:{infoHash:copy.hash},fileIds:[selected[0]!.id]});
    }
    return sources;
  }
  const originalSources = proof(before);
  const {owner,version} = before[0]!;
  const published = before.map(copy=>copy.item);
  const granted = f.db.query<{handoff:string},[string]>(`
    SELECT decision ->> '$.effects[0].action.handoff' AS handoff FROM lifecycle_engine_events
    WHERE acquisition_id=? AND decision ->> '$.effects[0].action.kind' IN ('publish','check-publication')`).all(owner);
  expect(granted).toHaveLength(2);
  for (const {handoff} of granted) {
    const grant = JSON.parse(handoff);
    expect(grant.items).toEqual(published);
    expect(grant.remainingItems).toEqual([items[2]]);
  }
  // Every false grant must invalidate the *whole* source proof, even when
  // asking for a single unchanged episode. Never damage a real publication.
  function rejected(mutate:()=>void) {
    const rollback = Error("Restore original handoff");
    try {
      f.db.transaction(() => {
        mutate();
        expect(()=>store.versionSources(version,owner)).toThrow("Unrelated staged source");
        for (const copy of before) expect(()=>store.reuseFiles([copy.item])).toThrow("Missing active files or origins");
        throw rollback;
      })();
    } catch (error) { if (error!==rollback) throw error; }
    expect(proof(before)).toEqual(originalSources);
  }
  // Keep the second grant intact. It cannot retroactively authorize the first.
  const changeGrant = f.db.query(`UPDATE lifecycle_engine_events SET decision=CASE
    WHEN ?1 IS NULL THEN json_remove(decision,'$.effects[0].action.handoff')
    ELSE json_set(decision,'$.effects[0].action.handoff',json(?1)) END
    WHERE id=(SELECT id FROM lifecycle_engine_events WHERE acquisition_id=?2
      AND decision ->> '$.effects[0].action.kind'='publish' ORDER BY turn LIMIT 1)`);
  for (const handoff of [
    null,
    {items:"malformed",remainingItems:[items[2]]},
    {items:[items[0],"renamed"],remainingItems:[items[2]]},
    {items:[items[0],items[0]],remainingItems:[items[2]]},
    {items:published,remainingItems:[items[0],items[2]]},
    {items:published,remainingItems:["unreserved"]},
    {items:[items[0],items[2]],remainingItems:[items[1]]},
  ]) rejected(()=>expect(changeGrant.run(handoff && JSON.stringify(handoff),owner).changes).toBe(1));
  rejected(()=>{
    // The held files and issued grant still agree, but a different reserved
    // member was dropped. A valid subset cannot excuse a damaged reservation.
    expect(f.db.query(`UPDATE lifecycle_acquisition_items SET reserved=0
      WHERE acquisition_id=? AND item_id=? AND reserved=1`).run(owner,items[2]!).changes).toBe(1);
  });
  await assertPlayback(before);
  const searches = app.count("search");
  // Each run starts a new worker with a fresh SQLite connection.
  await app.run();
  await assertPlayback(before);
  expect(proof(before)).toEqual(originalSources);
  expect(pending()).toEqual([items[2]]);
  expect(app.count("add-request")).toBe(2);
  expect(app.count("file-list")).toBe(2);
  const finale = singles[2]!;
  await poll(finale,"Finale","crash");
  await assertPlayback(before);
  expect(proof(before)).toEqual(originalSources);
  await app.run();
  const after = active();
  expect(after.slice(0,2)).toEqual(before);
  expect(after[2]).toMatchObject({item:items[2],owner:initial[1]!.owner,hash:sourceRow(f.root,finale).infoHash});
  await assertPlayback(after);
  expect(proof(before)).toEqual(originalSources);
  proof([after[2]!]);
  expect(scopes()).toEqual(initial);
  expect(pending()).toEqual([]);
  expect(app.count("search")).toBe(searches);
  expect(app.count("file-list")).toBe(3);
  expect(app.count("add-request")).toBe(3);
  expect(calls(f.root).filter(call=>call.kind==="accepted").map(call=>call.subject).sort())
    .toEqual(after.map(c=>c.hash).sort());
  expect(plex()).toHaveLength(3);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,after,scopes:initial});
},45_000);

test("Partial or lower quality season packs cannot displace working episodes", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, before, metadata, poll, assertPlayback } = await season(f, "tv-consolidation-rejected");
  await poll(pack("A Work S01E01-E02 1080p", [0, 1]), "Partial");
  await assertPlayback(before);
  await poll(pack("A Work S01 720p"), "Weaker");
  await assertPlayback(before);
  expect(app.count("file-list")).toBe(metadata);
  await poll(pack("A Work S01E01-E03 1080p", [0, 2]), "Missing");
  expect(app.count("file-list")).toBe(metadata + 1);
  await assertPlayback(before);
  expect(app.count("accepted")).toBe(3);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ before });
}, 45_000);

test("A same-size pack that fails local piece verification never starts or displaces playback", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, before, poll, assertPlayback } = await season(f, "tv-consolidation-mismatch");
  const row = pack("A Work S01 1080p", [0, 1, 2]);
  await poll(row, "WrongBytes", "crash");
  // Damage only the private copy after dispatch. The client has accepted
  // a read-only add, so a failed recheck must never authorize new writes.
  const record = JSON.parse(await readFile(join(f.root,sourceRow(f.root,row).infoHash+".json"),"utf8"));
  expect(record.seedOnly).toBe(true);
  const file = record.layout[0];
  expect((await stat(file)).nlink).toBe(1);
  const different = await readFile(file);
  different[different.length - 1] = different.at(-1)! ^ 1;
  await writeFile(file,different);
  await app.run();
  const checks = calls(f.root).filter(call => call.kind === "prefill").map(call => JSON.parse(call.subject));
  expect(checks).toEqual([expect.objectContaining({hash:sourceRow(f.root, row).infoHash,
    bytes:sourceRow(f.root, row).sizeBytes,downloaded:0,verified:false})]);
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("add-request")).toBe(4);
  const hashes = [...before.map(copy => copy.hash),sourceRow(f.root, row).infoHash!].sort();
  const registered = () => app.sql("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").flat();
  expect(registered()).toEqual(hashes);
  await app.run();
  expect(registered()).toEqual(hashes);
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("add-request")).toBe(4);
  await assertPlayback(before);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before});
}, 45_000);

test("An episode added to the catalog after consolidation starts from its own RSS release without replacing the pack", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, active, poll, assertPlayback, request, plex } = await season(f, "tv-consolidation-late");
  const complete = pack("A Work S01E01-E03 1080p");
  await poll(complete, "FirstThree");
  const after = active();
  expect(after.map(row => row.hash)).toEqual(Array(3).fill(sourceRow(f.root, complete).infoHash));
  await assertPlayback(after);
  const late: Offering = { title:"A Work S01E04 1080p",media:"tv",file:"video.mkv",
    path:"A Work S01E04 1080p.mkv",visible:false };
  const entry = app.tv.entry();
  entry.episodes.push({key:"tvdb:7005",title:"Fourth",airDate:"2020-01-04",runtimeMinutes:24,
    numbering:[{scheme:"tvdb:aired",season:1,episode:4,absolute:null,source:"verified-catalog"}]});
  await writeFile(join(f.root, "tv-catalog.json"), JSON.stringify(entry));
  // Only the native catalog timer fires. The viewer makes no second request.
  const next = new Map<ServiceKind,number>(serviceKinds.map(type => [type,Number.MAX_SAFE_INTEGER]));
  next.delete("tv_sync");
  const searches = app.count("search");
  scheduleTick(bindSchedule(f.db)(f.settings,false), next, Date.now());
  await app.run();
  expect(app.count("catalog-refresh")).toBe(1);
  expect(app.count("search")).toBe(searches);
  const items = f.repo.tv.requestedEpisodeIds(request.requestId);
  expect(items).toHaveLength(4);
  expect(active()).toEqual(after);
  expect(app.count("add-request")).toBe(4);
  await poll(late, "Fourth");
  const current = active();
  expect(current.slice(0,3)).toEqual(after);
  expect(current[3]).toMatchObject({item:"tv:"+request.targetId+":"+items[3],hash:sourceRow(f.root, late).infoHash});
  expect(app.count("add-request")).toBe(5);
  expect(app.count("prefill")).toBe(1);
  expect(plex().filter(p => p.includes(" - S01E04 - "))).toHaveLength(1);
  const view = await app.rpc("tv.myRequest", { requestId: request.requestId });
  expect(view.request.availableEpisodes).toBe(4);
  expect(offline).not.toHaveBeenCalled();
  await app.save({after,current});
}, 45_000);
