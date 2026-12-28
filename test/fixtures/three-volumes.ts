import { forBookAdmission, forQueueBookSelection } from "./inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import {model} from "./model";
import * as service from "../../src/library/service";
import {expect,spyOn} from "bun:test";
import bencode from "bencode";
import {mkdtempSync,realpathSync,rmSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {openDatabase} from "../../src/db";
import {inspectMetainfo} from "../../src/media/metainfo";
import {torrentCacheKeyFor} from "../../src/media/torrent-cache";
import type {TorrentRef} from "../../src/media/torrent-client";
import { testStores } from "./stores";
import {defaultSettings} from "@podible/application/settings";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {MockBookTorrentClient} from "../mocks/book-torrents";

class BatchClient extends MockBookTorrentClient {
  batches:string[][] = [];
  misroute = false;
  duringRead = () => {};
  async inspectGroup(refs:readonly TorrentRef[]) {
    this.batches.push(refs.map(ref => ref.nativeId));
    const snapshot = refs.map(ref => structuredClone(this.records.get(ref.nativeId)!.snapshot));
    if (this.misroute) snapshot[2] = snapshot[1]!;
    this.duringRead();
    return snapshot;
  }
}

export function threeVolumes(audio?: readonly Buffer[]) {
  const root = realpathSync(mkdtempSync(join(tmpdir(),"transfer-group-")));
  const file = join(root,"app.sqlite");
  let db = openDatabase(file);
  let repo = testStores(db);
  const settings = defaultSettings({libraryRoot:root});
  repo.settings.ensureSettings();
  repo.settings.updateSettings(settings);
  const client = new BatchClient(join(root,".podible","downloads"));
  const reader = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
  const book = repo.catalog.createBook({title:"Three volumes",author:"An Author"});
  repo.catalog.recordRequest(book.id,reader.id);
  const payload = (i:number) => audio ? audio[i]! : Buffer.from("%PDF-1.4\nAn example.");
  const parts = ["one","two","three"].map((title,i) => {
    const torrentBytes = bencode.encode({info:{name:title+(audio?".mp3":".pdf"),length:payload(i).length,
      "piece length":16384,pieces:Buffer.alloc(20)}});
    const infoHash = inspectMetainfo(torrentBytes).infoHash;
    const source = {provider:"fixture",providerGuid:title,url:"https://fixture.invalid/"+title,infoHash};
    repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
    return {...source,title,torrentBytes};
  });
  const hashes = parts.map(part => part.infoHash);
  const owners = new Map<number,string>();
  function owner(index:number) {
    const acquisitionId = owners.get(index);
    if (!acquisitionId) throw Error("Part has not been admitted");
    return acquisitionId;
  }
  const op = (index:number) => repo.operations.get("acquisition:" + owner(index))!;
  const job = (index:number) => repo.jobs.getJob(repo.jobs.acquisitionReceipt(owner(index)))!;
  let review:ReturnType<typeof model>|undefined;
  const tick = () => operationDispatcher({db: repo.db,getSettings:()=>settings,bookTorrentClient:client,modelProvider:review?.provider,
    downloadNetworkAvailable:async () => true,onLog(){}})();
  const queue = (indices:number[]) => {
    const result = queueBookSelection(forQueueBookSelection(repo),{bookId:book.id,mediaType:"ebook",
    parts:indices.map(i=>({...parts[i]!,guid:parts[i]!.providerGuid,mediaType:"ebook"}))});
    for (const index of indices) owners.set(index,result.acquisitionId);
    return {...result,receipt:repo.jobs.acquisitionReceipt(result.acquisitionId)};
  };
  let single:number|undefined;
  return {queue,root,settings,client,hashes,op,job,tick,book,reader,parts,
    get db() {return db;},
    get repo() {return repo;},
    async one(index:number, _mode:"manual") {
      const result = queue([index]);
      expect(await tick()).toBe(true);
      expect(op(index)).toMatchObject({stage:"observe-transfer",status:"waiting"});
      single = index;
      return result;
    },
    renew() {
      repo.catalog.recordRequest(book.id,reader.id);
      const {acquisitionId} = service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]);
      return acquisitionId && repo.jobs.acquisitionReceipt(acquisitionId);
    },
    async automatic(count=3) {
      settings.agents.apiKey="fixture";
      repo.settings.updateSettings(settings);
      const selected = parts.slice(0,count);
      review = model([
        {primaryQuery:"Three volumes An Author",alternateQuery:null},
        {selections:[{parts:selected.map((_,i)=>i)}],confidence:1,reason:"In reading order"},
        ...selected.map(()=>({selectedIndices:[0],confidence:1,reason:"Single PDF"})),
      ]);
      const search = spyOn(service,"runSearchBatch").mockResolvedValue({
        results:selected.map(({torrentBytes,...part},i)=>({...part,guid:part.providerGuid,
          title:"Three volumes An Author English "+part.title+" PDF",mediaType:"ebook" as const,
          sizeBytes:100,seeders:10-i,leechers:0,raw:{}})),failures:[],
      });
      try {
        const {acquisitionId}=service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]);
        if (!acquisitionId) throw Error("No admitted book acquisition");
        selected.forEach((_,i)=>owners.set(i,acquisitionId));
        const jobId=repo.jobs.acquisitionReceipt(acquisitionId);
        expect(await tick()).toBe(true);
        expect(op(0)).toMatchObject({stage:"observe-transfer",status:"waiting"});
        return jobId;
      } finally {search.mockRestore();}
    },
    async start() {
      const {receipt:jobId} = queue([0,1,2]);
      expect(await tick()).toBe(true);
      expect(op(0)).toMatchObject({stage:"observe-transfer",status:"waiting"});
      return jobId;
    },
    reopen() {db.close();db=openDatabase(file);repo=testStores(db);},
    complete(i:number) {
      const record = client.records.get(hashes[i]!)!;
      const bytes = payload(i);
      writeFileSync(record.files[0]!.path,bytes);
      Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
      if (i===single) expect(repo.operations.signalTransfers("torrent:"+hashes[i])).toBe(1);
    },
    signal(i:number) {return repo.operations.signalTransfers("torrent:"+hashes[i]);},
    expireBackoff(i:number) {
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failures>0",[op(i).id]).changes).toBe(1);
    },
    withdraw() {return repo.catalog.withdrawRequest(book.id,reader.id);},
    [Symbol.dispose]() {db.close();rmSync(root,{recursive:true,force:true});},
  };
}
