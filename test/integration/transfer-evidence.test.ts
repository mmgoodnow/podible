import { forQueueBookSelection, forRegisterBookDownload, forRegistration } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { bookContentRoot } from "../../src/library/book-storage";
import { queueBookSelection } from "../../src/media/book-selection";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { inspectMetainfo } from "../../src/media/metainfo";
import { registerLibraryDownload } from "../../src/media/transfer-manager";
import { registerBookDownload } from "../fixtures/register-book";
import { threeVolumes } from "../fixtures/three-volumes";

test("a second listing for a live book writer cannot join a moved client registration", async () => {
  using f = threeVolumes();
  await f.one(0,"manual");
  const {provider,torrentBytes,infoHash} = f.parts[0]!;
  const alias = {provider,providerGuid:"alias",url:"https://fixture.invalid/alias"};
  f.repo.registrationCache.put({...alias,infoHash,torrentBytes,key:torrentCacheKeyFor(alias)});
  const {jobId} = queueBookSelection(forQueueBookSelection(f.repo),{bookId:f.book.id,mediaType:"ebook",
    parts:[{...alias,guid:alias.providerGuid,title:"Another listing",mediaType:"ebook"}]});
  const {snapshot} = f.client.records.get(infoHash)!;
  snapshot.location = {...snapshot.location,relativePath:"moved"};
  using add = spyOn(f.client,"ensureAdded");
  await expect(f.tick()).rejects.toThrow("changed identity or layout");
  expect(f.repo.jobs.getJobStatus(jobId)).not.toBe("succeeded");
  expect(f.repo.bookReleases.forHash(infoHash)).toHaveLength(1);
  expect(add).not.toHaveBeenCalled();
});

test("a manifest-only join observes the exact writer and cannot recreate it", async () => {
  using f = threeVolumes();
  await f.start();
  const {torrentBytes,infoHash} = f.parts[0]!;
  const {registrationId,root_path} = f.repo.bookTorrents.get(infoHash)!;
  const {ref,location} = f.client.records.get(infoHash)!.snapshot;
  using add = spyOn(f.client,"ensureAdded");
  const picks:number[] = [];
  const join = (boundId=registrationId,verify?:()=>Promise<boolean>) => registerLibraryDownload(forRegistration(f.repo),{
    client:f.client,join:{downloadId:registrationId,ref,completed:verify && {
      accepts:row => row.complete,verifyFiles:verify,record() { throw Error("Unexpected observation write"); },
    }},intent:{location},
    metadata:{infoHash,files:inspectMetainfo(torrentBytes).files},
    layout:{rootId:location.rootId,downloadRoot:root_path,contentRoot:bookContentRoot(f.root),owner:"Podible Books"},
    acquisitionId:f.book.id,offerKey:"join",assertActive(){},blocked:()=>false,
    records:{
      torrent:(clientId,nativeId) => f.repo.reuse.reuseTorrent({clientId,nativeId}),
      bindDownload:() => boundId,
    },
    recordPick(_,__,id) { expect(f.db.inTransaction).toBe(true); picks.push(id); },
  });
  expect(await join()).toMatchObject({ref,location,existingId:registrationId});
  await expect(join(registrationId + 1)).rejects.toThrow("Shared transfer changed");
  f.complete(0);
  const {snapshot} = f.client.records.get(infoHash)!;
  snapshot.registrationDigest = "a".repeat(64);
  await expect(join(registrationId,async () => {
    snapshot.registrationDigest = "b".repeat(64);
    return true;
  })).rejects.toThrow("Registration changed during member verification");
  f.client.records.delete(infoHash);
  await expect(join()).rejects.toThrow("record is missing");
  expect(picks).toEqual([registrationId]);
  expect(add).not.toHaveBeenCalled();
});

test.each(["piece-mismatch","storage"] as const)("a shared reservation rejects %s before joining", async fault => {
  using f = threeVolumes();
  await f.start();
  const {torrentBytes,infoHash} = f.parts[0]!;
  const {snapshot} = f.client.records.get(infoHash)!;
  if (fault === "storage") snapshot.errorKind = fault;
  else snapshot.integrityError = fault;
  using add = spyOn(f.client,"ensureAdded");
  let bound = false;
  await expect(registerBookDownload(forRegisterBookDownload(f.repo),f.settings,f.book.id,torrentBytes,{bookTorrentClient:f.client},
    () => { bound = true; },"ebook")).rejects.toThrow(fault === "storage" ? "storage error" : "Unverified registration files");
  expect(bound).toBe(false);
  expect(add).not.toHaveBeenCalled();
});

test("replacing the original admission during a lost-reply read fences settlement", async () => {
  using f = threeVolumes();
  const {torrentBytes,infoHash} = f.parts[0]!;
  const key = {clientId:f.client.id,infoHash};
  let binds = 0;
  const submit = () => registerBookDownload(forRegisterBookDownload(f.repo),f.settings,f.book.id,torrentBytes,
    {bookTorrentClient:f.client},() => ++binds,"ebook");
  f.client.failAddReplyOnce = true;
  await expect(submit()).rejects.toThrow("Lost add acknowledgment");
  f.reopen();
  const journal = f.repo.registrations;
  const old = journal.state(key).users[0]!;
  const inspect = f.client.inspect.bind(f.client);
  using read = spyOn(f.client,"inspect").mockImplementationOnce(async ref => {
    const row = await inspect(ref);
    f.repo.jobs.transaction(() => {
      journal.release(key,old.token);
      journal.admit(key,old.operationId);
    });
    return row;
  });
  await expect(submit()).rejects.toThrow("no valid producer admission");
  expect(binds).toBe(0);
  expect(journal.state(key).users).toHaveLength(1);
  expect(await submit()).toBe(1);
  expect(journal.state(key).users).toEqual([]);
  expect(f.client.adds).toEqual([infoHash]);
});
