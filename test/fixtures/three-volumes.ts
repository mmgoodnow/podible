import { runSnatchGroup } from "../fixtures/snatch";
import {expect} from "bun:test";
import bencode from "bencode";
import {mkdtempSync,realpathSync,rmSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {openDatabase} from "../../src/db";
import {runSnatch,admitBookFormats} from "../../src/library/service";
import {inspectMetainfo} from "../../src/media/metainfo";
import {torrentCacheKeyFor} from "../../src/media/torrent-cache";
import type {TorrentRef} from "../../src/media/torrent-client";
import {BooksRepo} from "../../src/repo";
import {defaultSettings} from "../../src/settings";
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
  let repo = new BooksRepo(db);
  const settings = defaultSettings({libraryRoot:root});
  repo.ensureSettings();
  repo.updateSettings(settings);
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
  const job = (i:number) => repo.listReleaseDownloadJobs(repo.bookReleases.byInfoHash(hashes[i]!)!.id)[0]!;
  const op = (i:number) => repo.operations.get(repo.getJobExecution(job(i).id)!.run_id)!;
  const tick = () => operationDispatcher({repo,getSettings:()=>settings,bookTorrentClient:client,
    downloadNetworkAvailable:async () => true,onLog(){}})();
  return {root,settings,client,hashes,op,job,tick,book,reader,parts,
    get db() {return db;},
    get repo() {return repo;},
    async one(index:number, mode:"automatic"|"manual"|"join") {
      const {torrentBytes,...part} = parts[index]!;
      const item = {bookId:book.id,mediaType:"ebook" as const};
      if (mode === "automatic") {
        const result = await runSnatchGroup(repo,settings,{...item,parts:[part],
          manifestation:{label:null,editionNote:null,selectionNote:"First choice"}},
          {automatic:true,requiresDemand:true,bookTorrentClient:client});
        return result.results[0]!;
      }
      return runSnatch(repo,settings,{...item,...part},{bookTorrentClient:client,
        registration:mode === "join" ? {restore:()=>torrentBytes,pin(){},bound(){}} : undefined});
    },
    renew() {
      repo.catalog.recordRequest(book.id,reader.id);
      return admitBookFormats(repo,book.id,["ebook"]).jobId;
    },
    async start(state:"downloading"|"inactive" = "downloading") {
      await runSnatchGroup(repo,settings,{bookId:book.id,mediaType:"ebook",manifestation:{label:null,editionNote:null},parts},
        {automatic:true,requiresDemand:true,bookTorrentClient:client});
      for (const hash of hashes) client.records.get(hash)!.snapshot.state = state;
      expect(client.batches).toHaveLength(0);
    },
    reopen() {db.close();db=openDatabase(file);repo=new BooksRepo(db);},
    complete(i:number) {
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
    [Symbol.dispose]() {db.close();rmSync(root,{recursive:true,force:true});},
  };
}
