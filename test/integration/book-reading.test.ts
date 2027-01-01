import {expect, setSystemTime, test} from "bun:test";
import bencode from "bencode";
import {createHash} from "node:crypto";
import {dirname} from "node:path";
import {mkdirSync,readFileSync,writeFileSync} from "node:fs";
import {admitBookFormats} from "../../src/library/service";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {bookOffer, bookProviders, bookTorrent} from "../fixtures/book-providers";
import {forBookAdmission} from "../fixtures/inputs";
import {recording} from "../fixtures/three-volumes";
import {silentMp3} from "../mocks/book-torrent";

// Real worker and file inspection, with only the indexer and torrent client substituted.
test("the worker rejects misleading book titles and preserves multipart gaps through publication", async () => {
  for (const [title, author, release, member, expected] of [
    ["Dune", "Frank Herbert", "Dune Messiah Frank Herbert", "Dune", "skip"],
    ["Dune", "Frank Herbert", "Dune Brian Herbert", "Dune Brian Herbert", "skip"],
    ["Dune", "Frank Herbert", "Dune Frank Herbert", "Frank Herbert - Dune Messiah", "skip"],
    ["Dune", "Frank Herbert", "Dune Messiah by Frank Herbert [English / MP3]", "Dune", "skip"],
    ["Dune", "Frank Herbert", "Dune by Frank Herbert [English / MP3]", "Frank Herbert - Dune", "play"],
    ["Dune", "Frank Herbert", "Dune by Frank Herbert", "Frank Herbert - Dune", "play"],
    ["Red Rising", "Pierce Brown", "Red Rising Pierce Brown GA Vol II", "Red Rising Pierce Brown GA Vol II", "wait"],
    ["1984", "George Orwell", "1984 George Orwell", "1984", "play"],
  ] as const) {
    using f=recording();
    const book=f.repo.catalog.createBook({title,author});
    f.repo.catalog.recordRequest(book.id,f.reader.id);
    const bytes=silentMp3();
    const offer=bookTorrent(release+" MP3",member+".mp3",bytes);
    const io=bookProviders(f.client,()=>[offer]);
    using ports=io.ports();
    const tick=()=>operationDispatcher({db:f.db,getSettings:()=>f.settings,onLog(){}})();
    const {acquisitionId}=admitBookFormats(forBookAdmission(f.repo),book.id,["audio"]);
    expect(await tick()).toBe(true);
    expect(io.searches).toBeGreaterThan(0);
    expect(f.client.adds,release+" / "+member).toEqual(expected==="skip" ? [] : [offer.infoHash]);
    if (expected!=="skip") {
      const row=f.client.records.get(offer.infoHash)!;
      writeFileSync(row.files[0]!.path,bytes);
      Object.assign(row.snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
      f.reopen();
      setSystemTime(f.repo.operations.get("acquisition:"+acquisitionId)!.due_ms+2);
      expect(await tick()).toBe(true);
    }
    expect(!!f.repo.assets.editions(book.id).audio,release).toBe(expected==="play");
  }
},15000);

async function publishInOrder(stems: [string, string], accepted = true) {
  using f=recording();
  const book=f.repo.catalog.createBook({title:"The Amber Grove",author:"J Lane"});
  f.repo.catalog.recordRequest(book.id,f.reader.id);
  const payloads=[Buffer.concat([silentMp3(),silentMp3()]),silentMp3()];
  const files=payloads.map((bytes,i)=>({path:[stems[i]+".mp3"],length:bytes.length}));
  const pieces=createHash("sha1").update(Buffer.concat(payloads)).digest();
  const offer=bookOffer("The Amber Grove by J Lane [English / MP3]",
    bencode.encode({info:{name:"The Amber Grove", "piece length":16384, pieces, files}}));
  using ports=bookProviders(f.client,()=>[offer]).ports();
  const tick=()=>operationDispatcher({db:f.db,getSettings:()=>f.settings,onLog(){}})();
  const {acquisitionId}=admitBookFormats(forBookAdmission(f.repo),book.id,["audio"]);
  expect(await tick()).toBe(true);
  if (!accepted) {
    expect(f.client.adds).toEqual([]);
    expect(f.repo.assets.editions(book.id).audio).toBeNull();
    return;
  }
  expect(f.client.adds).toEqual([offer.infoHash]);
  const row=f.client.records.get(offer.infoHash)!;
  for (const file of row.files) {
    mkdirSync(dirname(file.path),{recursive:true});
    writeFileSync(file.path,payloads[file.index]);
  }
  Object.assign(row.snapshot,{state:"seeding",complete:true,bytesDone:offer.sizeBytes});
  f.reopen();
  setSystemTime(f.repo.operations.get("acquisition:"+acquisitionId)!.due_ms+2);
  expect(await tick()).toBe(true);
  const audio=f.repo.assets.editions(book.id).audio;
  const played=audio?.containers.flatMap(asset=>f.repo.assets.getAssetFiles(asset.id).map(file=>readFileSync(file.path).length));
  expect(played).toEqual([payloads[1].length,payloads[0].length]);
}

test("an unnumbered listing can publish one ordered recording from numbered files after restart", async () => {
  await publishInOrder(["AmberGrovePart2","AmberGrovePart1"]);
},15000);

test("the worker publishes chapter ranges in playback order after restart and rejects gaps and overlaps", async () => {
  await publishInOrder(["AmberGrove10-19","AmberGrove00-09"]);
  await publishInOrder(["AmberGrove11-19","AmberGrove00-09"], false);
  await publishInOrder(["AmberGrove09-19","AmberGrove00-09"], false);
},15000);
