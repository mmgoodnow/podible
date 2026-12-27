import { expect, spyOn, test } from "bun:test";
import type { TorrentGuard, TorrentRef, TorrentSnapshot } from "../../src/media/torrent-client";
import { scopedDownloadControls, scopedSeedClient } from "../../src/media/transfer-controls";
import { transferAction } from "../fixtures/transfer-action";

test("lost add recovery cannot spend the original intent on another dispatch", async () => {
  await using f = await transferAction();
  using add = spyOn(f.client,"ensureAdded");
  f.client.failAddReplyOnce = true;
  await expect(f.send()).rejects.toThrow("Lost add acknowledgment");
  expect(f.feed.session().state.transfers).toHaveLength(0);
  f.lost();
  // A second call with the obsolete add must fail the physical preflight.
  await expect(f.send()).rejects.toThrow("Unexpected existing registration");
  expect(add).toHaveBeenCalledTimes(1);
  expect(f.feed.session().state.transfers).toHaveLength(0);
  await f.feed.reply();
  expect(add).toHaveBeenCalledTimes(1);
  expect(f.feed.session().state.transfers).toHaveLength(1);
  expect(f.feed.session().state.intents.filter(i=>i.action.kind==="add")).toHaveLength(1);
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
