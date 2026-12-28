import { forBookAdmission, forQueueBookSelection } from "./inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import { bookProviders, bookTorrent } from "./book-providers";
import * as service from "../../src/library/service";
import {expect,setSystemTime} from "bun:test";
import {mkdtempSync,realpathSync,rmSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {openDatabase} from "../../src/db";
import type {TorrentRef} from "../../src/media/torrent-client";
import { testStores } from "./stores";
import {defaultSettings} from "@podible/application/settings";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {silentMp3} from "../mocks/book-torrent";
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

export function recording() {
  return threeVolumes([1,2,3].map(n => Buffer.concat(Array(n).fill(silentMp3()))));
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
  const mediaType = audio ? "audio" : "ebook";
  const parts = [0,1,2].map(i => {
    const name = "Three volumes An Author English" + (audio ? " Part "+(i+1)+" of 3" : " Volume "+(i+1));
    return bookTorrent(name + (audio ? " MP3" : " PDF"),name + (audio ? ".mp3" : ".pdf"),payload(i));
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
  let available = parts;
  const io = bookProviders(client,() => available);
  const tick = async () => {
    using providers = io.ports();
    return await operationDispatcher({db:repo.db,getSettings:()=>settings,onLog(){}})();
  };
  const queue = (indices:number[]) => {
    available = indices.map(i => parts[i]!);
    const result = queueBookSelection(forQueueBookSelection(repo),{bookId:book.id,mediaType,
    parts:indices.map(i=>({...parts[i]!,guid:parts[i]!.providerGuid,mediaType}))});
    for (const index of indices) owners.set(index,result.acquisitionId);
    return {...result,receipt:repo.jobs.acquisitionReceipt(result.acquisitionId)};
  };
  function due(i:number) {
    setSystemTime(op(i).due_ms+1);
  }
  function expectGroup() {
    expect(client.adds,"All three transfers must be registered before the first finishes").toEqual(hashes);
  }
  return {queue,root,settings,expectGroup,provider:io.provider,due,owner,get searches(){return io.searches;},client,hashes,op,job,tick,book,reader,parts,
    get db() {return db;},
    get repo() {return repo;},
    async one(index:number, _mode:"manual") {
      const result = queue([index]);
      expect(await tick()).toBe(true);
      expect(op(index)).toMatchObject({stage:"run",status:"waiting"});
      return result;
    },
    async automatic(count=3) {
      available = parts.slice(0,count);
      const {acquisitionId}=service.admitBookFormats(forBookAdmission(repo),book.id,[mediaType]);
      if (!acquisitionId) throw Error("No admitted book acquisition");
      available.forEach((_,i)=>owners.set(i,acquisitionId));
      const jobId=repo.jobs.acquisitionReceipt(acquisitionId);
      expect(await tick()).toBe(true);
      expect(op(0)).toMatchObject({stage:"run",status:"waiting"});
      return jobId;
    },
    async start() {
      const {receipt:jobId} = queue([0,1,2]);
      expect(await tick()).toBe(true);
      expectGroup();
      expect(op(0)).toMatchObject({stage:"run",status:"waiting"});
      return jobId;
    },
    reopen() {db.close();db=openDatabase(file);repo=testStores(db);},
    complete(i:number) {
      expect(client.records.has(hashes[i]!),"Missing registration for part "+(i+1)).toBe(true);
      const record = client.records.get(hashes[i]!)!;
      const bytes = payload(i);
      writeFileSync(record.files[0]!.path,bytes);
      Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
    },
    signal(i:number) {return repo.operations.signalTransfers("torrent:"+hashes[i]);},
    expireBackoff(i:number) {
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failures>0",[op(i).id]).changes).toBe(1);
    },
    withdraw() {return repo.catalog.withdrawRequest(book.id,reader.id);},
    [Symbol.dispose]() {setSystemTime();db.close();rmSync(root,{recursive:true,force:true});},
  };
}
