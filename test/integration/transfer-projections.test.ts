import { forPrepareBookDownload, forRegistration } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { prepareBookDownload } from "../../src/media/book-torrents";
import { inspectMetainfo } from "../../src/media/metainfo";
import type { TorrentGuard, TorrentRef, TorrentSnapshot } from "../../src/media/torrent-client";
import { scopedDownloadControls, scopedSeedClient } from "../../src/media/transfer-controls";
import { commitRegistration, registerLibraryDownload } from "../../src/media/transfer-manager";
import { threeVolumes } from "../fixtures/three-volumes";

test("a scoped client cannot spend a lost add's hold outside the locked download decision", async () => {
  using f = threeVolumes();
  const {torrentBytes:metainfo,infoHash} = f.parts[0]!;
  const identity = {clientId:f.client.id,nativeId:infoHash};
  const users = () => f.repo.registrations.state({clientId:identity.clientId,infoHash}).users;
  let sends = 0, picks = 0;
  f.client.beforeAdd = () => { sends++; };
  f.client.failAddReplyOnce = true;
  const prepare = () => prepareBookDownload(forPrepareBookDownload(f.repo),f.settings,f.book.id,
    {bytes:metainfo,metadata:inspectMetainfo(metainfo)}, {bookTorrentClient:f.client}, () => { picks++; }, "ebook");
  const step = await prepare();
  if ("history" in step) throw Error("Expected a new book registration");
  await expect(registerLibraryDownload(forRegistration(f.repo),step)).rejects.toThrow("Lost add acknowledgment");
  expect(users()).toHaveLength(1);
  expect(picks).toBe(0);
  const {client,intent:{location}} = step;
  expect(Object.keys(client).sort()).toEqual(["capabilities","ensureAdded","id","inspect"]);
  await expect(client.ensureAdded({location,metainfo})).rejects.toThrow("approved download dispatch");
  await expect(commitRegistration(forRegistration(f.repo),{
    identity,operationId:users()[0]!.operationId,prior:"fresh",mode:"download",location,
    client,metainfo:()=>metainfo,assertActive() {},bind() { throw Error("Unexpected second binding"); },
  })).rejects.toThrow("approved download dispatch");
  expect(sends).toBe(1);
  expect(users()).toHaveLength(1);
  f.reopen();
  const retry = await prepare();
  if ("history" in retry) throw Error("Expected reconciliation");
  await registerLibraryDownload(forRegistration(f.repo),retry);
  expect(sends).toBe(1);
  expect(picks).toBe(1);
  expect(users()).toEqual([]);
});

test("projected seal checks ownership at the last provider read and fences the reply", async () => {
  const ref = {clientId:"books",nativeId:"a".repeat(40)};
  const location = {rootId:"books",relativePath:ref.nativeId};
  const seen:TorrentSnapshot = {ref,location,state:"inactive",complete:true,bytesDone:1,sizeBytes:1,
    downloadBytesPerSecond:0,message:null,observedAt:new Date().toISOString()};
  let active = true, owned = true, revoke = true, sends = 0;
  const provider = {
    id:ref.clientId, async resume() {},
    async sealDownload(pin:TorrentRef, guard?:TorrentGuard) {
      expect(this).toBe(provider);
      expect(pin).toEqual(ref);
      expect(pin).not.toBe(ref);
      await Promise.resolve();
      owned = !revoke;
      guard!(seen);
      sends++;
      active = false;
    },
  };
  const controls = scopedDownloadControls(provider,{
    active() { if (!active) throw Error("Lost lease"); },
    owned() { if (!owned) throw Error("Lost owner"); return location; },
  });
  expect(controls.resumeWhenStable).toBeUndefined();
  const seal = controls.sealDownload!;
  await expect(seal(ref,()=>{})).rejects.toThrow("Lost owner");
  owned = true;
  revoke = false;
  await expect(seal(ref,()=>{ throw Error("Changed proof"); })).rejects.toThrow("Changed proof");
  expect(sends).toBe(0);
  await expect(seal(ref,()=>{})).rejects.toThrow("Lost lease");
  await expect(seal(ref,()=>{})).rejects.toThrow("Lost lease");
  expect(sends).toBe(1);
});

test("the seed monitor cannot start a seed or forget a different registration", async () => {
  const ref = {clientId:"items",nativeId:"b".repeat(40)};
  const location = {rootId:"items",relativePath:"reuse/first"};
  const forgotten:string[] = [];
  const client = {
    id:ref.clientId,capabilities:{readOnlySeeding:true,optimisticSeeding:true},
    async inspect():Promise<never> { throw Error("Unexpected inspection"); },
    async quiesce() {},async removeRecord() {},async resumeSeedOnly() {},
    async forgetSeedOnlyIntent(pin:TorrentRef,where:typeof location) {
      expect(this).toBe(client);
      forgotten.push(pin.nativeId+":"+where.relativePath);
    },
  };
  const monitor = scopedSeedClient(client,{ref,location},()=>{},"monitor");
  expect("resumeSeedOnly" in monitor).toBe(false);
  const forget = monitor.forgetSeedOnlyIntent!;
  await expect(forget({...ref,nativeId:"other"},location)).rejects.toThrow("Seed registration changed");
  await expect(forget(ref,{...location,relativePath:"reuse/second"})).rejects.toThrow("Seed registration changed");
  await forget(ref,location);
  expect(forgotten).toEqual([ref.nativeId+":reuse/first"]);
});
