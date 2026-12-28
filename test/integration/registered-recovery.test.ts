import { expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { createHash } from "node:crypto";
import { mkdir, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { InventoryStore, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { finalizeCanonicalDownloadFile, prepareCanonicalDownload, sealCanonicalDownload } from "../../src/media/canonical-download";
import { books, linkedFamilies } from "../../src/media/formats";
import { RecoveryService } from "../../src/media/recovery";
import { album, albumClients, tracks, workId } from "../fixtures/album";
import { forRecoveryService } from "../fixtures/inputs";
import { addEdition, fixture } from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof fixture>>;
const keyFor = (id:string) => ({namespace:"item" as const,id});
const command = (key:ReturnType<typeof keyFor>, expectedRevision:string) =>
  ({operationId:crypto.randomUUID(), targets:[{key,expectedRevision,action:"queue-acquisition" as const}]});

function reserved(f:Host) {
  return f.db.query(`SELECT m.item_id FROM lifecycle_acquisition_items m
    JOIN operations o ON o.id='acquisition:'||m.acquisition_id AND o.kind='acquisition'
    WHERE m.reserved=1 ORDER BY m.item_id`).values().flat();
}

test("ebook loss admits only the requested format even with an ordered family installed", async () => {
  await using f = await fixture();
  const {services} = albumClients(f.root);
  const {file,item} = await addEdition(f);
  const key = keyFor(item);
  const service = new RecoveryService(forRecoveryService(f.repo,services),services);
  await unlink(file);
  const preview = service.preview({targets:[key]}).resources[0]!;
  expect(preview).toMatchObject({action:"queue-acquisition",canonical:{state:"missing"}});
  expect(service.recover(command(key,preview.revision)).results[0]!.status).toBe("queued");
  expect(reserved(f)).toEqual([item]);
});

test("missing, duplicate, or mismatched registrations cannot inspect storage or invalidate a selection", async () => {
  await using f = await fixture();
  const {file,item} = await addEdition(f);
  const key = keyFor(item);
  await unlink(file);
  const inputs = forRecoveryService(f.repo);
  const approved = new RecoveryService(inputs).preview({targets:[key]}).resources[0]!;
  expect(approved.action).toBe("queue-acquisition");
  using read = spyOn(inputs, "readSettings");
  for (const registrations of [[], [books,books], linkedFamilies.descriptors] as const) {
    if (registrations === linkedFamilies.descriptors)
      f.db.run("UPDATE lifecycle_works SET family='movies' WHERE id=(SELECT work_id FROM lifecycle_items WHERE id=?)",[item]);
    const service = new RecoveryService(inputs,{registrations});
    expect(service.preview({targets:[key]}).resources[0]!.action).toBe("blocked");
    const attempt = command(key,approved.revision);
    expect(service.recover(attempt).results[0]!.status).toBe("blocked");
    expect(service.operation({operationId:attempt.operationId}).status).toBe("not-found");
    expect(() => f.repo.contentLoss.invalidate(key,null,[approved.canonical.files[0]!.id],crypto.randomUUID(),registrations)).toThrow();
    expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active'").values()).toEqual([[item]]);
  }
  expect(read).not.toHaveBeenCalled();
  expect(reserved(f)).toEqual([]);
});

async function pack(f:Host, shared:boolean) {
  const {services} = albumClients(f.root);
  const {contentRoot,downloadRoot:sourceRoot} = services.storage;
  const items = [...tracks,...Array.from({length:19},(_,i)=>({...tracks[0]!,id:workId+":extra:"+i}))];
  const clientId = "fixture";
  await mkdir(sourceRoot);
  const payloads = items.map((_,i)=>Buffer.from("recording " + i));
  const metainfo = bencode.encode({info:{name:"sets",
    files:payloads.map((bytes,i)=>({length:bytes.length,path:[i+".flac"]})),
    "piece length":16384, pieces:createHash("sha1").update(Buffer.concat(payloads)).digest()}});
  const plan = (await prepareCanonicalDownload({contentRoot,sourceRoot,clientId,metainfo,allowCreate:true}))!;
  for (const [i,file] of plan.files.entries()) await writeFile(join(sourceRoot,file.path),payloads[i]!);
  await sealCanonicalDownload(contentRoot,sourceRoot,{id:clientId,sealDownload:async()=>{}},{clientId,nativeId:plan.infoHash});
  const files = await Promise.all(plan.files.map(async file => {
    const proof = (await finalizeCanonicalDownloadFile(contentRoot,sourceRoot,join(sourceRoot,file.path),file.size))!;
    return {...proof,path:join(contentRoot,proof.relativePath)};
  }));
  new LifecycleStore(f.db).request({id:crypto.randomUUID(),userId:f.user.id,family:album.family,workId,items});
  f.db.transaction(() => {
    const inventory = new InventoryStore(f.db), store = new VersionStore(f.db);
    for (const file of files) inventory.claim(file);
    store.record({id:"pack",acquisitionId:null,createdAt:new Date().toISOString(),items:items.map(({id},i)=>({
      itemId:id,files:[{id:files[shared ? 0 : i]!.id,sequence:0}],
    }))});
    for (const item of items) store.publish(item.id,"pack");
  })();
  await unlink(files[0]!.path);
  return {services,items,key:keyFor(items[0]!.id),lost:files[0]!.id};
}

test("one lost track in a 21-track request fences only its file and reserves only the approved track", async () => {
  await using f = await fixture();
  const {services,items,key,lost} = await pack(f,false);
  const service = new RecoveryService(forRecoveryService(f.repo,services),services);
  const preview = service.preview({targets:[key]}).resources[0]!;
  expect(preview.action).toBe("queue-acquisition");
  expect(preview.canonical.files.map(file=>file.id)).toEqual([lost]);
  // A separate gap in the original request must not hitch a ride on this approval.
  f.db.transaction(() => new VersionStore(f.db).unpublish(items[1]!.id,"pack"))();
  const approved = command(key,preview.revision);
  const result = service.recover(approved);
  expect(result.results[0]!.status).toBe("queued");
  expect(reserved(f)).toEqual([key.id]);
  expect(f.db.query("SELECT item_id,reference FROM lifecycle_events WHERE event='content-lost'").values()).toEqual([[key.id,lost]]);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat())
    .toEqual(items.slice(2).map(item=>item.id).sort());
  await f.reopen();
  expect(new RecoveryService(forRecoveryService(f.repo,services),services).recover(approved)).toEqual(result);
});

test("one lost object shared by 21 tracks cannot bypass the joint invalidation limit", async () => {
  await using f = await fixture();
  const {services,key} = await pack(f,true);
  const service = new RecoveryService(forRecoveryService(f.repo,services),services);
  const preview = service.preview({targets:[key]}).resources[0]!;
  expect(preview.action).toBe("blocked");
  expect(preview.reasons.map(r=>r.code)).toContain("mutation-limit");
  expect(service.recover(command(key,preview.revision)).results[0]!.status).toBe("blocked");
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active'").all()).toHaveLength(21);
  expect(reserved(f)).toEqual([]);
});

test("a later selector of the same file in another version blocks the approved loss", async () => {
  await using f = await fixture();
  const {services,items,key,lost} = await pack(f,false);
  const service = new RecoveryService(forRecoveryService(f.repo,services),services);
  const preview = service.preview({targets:[key]}).resources[0]!;
  expect(preview.action).toBe("queue-acquisition");
  f.db.transaction(() => {
    const versions = new VersionStore(f.db), itemId = items[1]!.id;
    versions.record({id:"other",acquisitionId:null,createdAt:new Date().toISOString(),
      items:[{itemId,files:[{id:lost,sequence:0}]}]});
    versions.publish(itemId,"other");
  })();
  expect(service.preview({targets:[key]}).resources[0]!.reasons.map(r=>r.code)).toContain("loss-invalidation-blocked");
  expect(service.recover(command(key,preview.revision)).results[0]!.status).toBe("blocked");
  expect(() => f.repo.contentLoss.invalidate(key,null,[lost],crypto.randomUUID(),services.registrations))
    .toThrow("joint invalidation");
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active'").all()).toHaveLength(21);
  expect(reserved(f)).toEqual([]);
});
