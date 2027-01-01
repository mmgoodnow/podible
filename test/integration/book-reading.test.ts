import {expect, setSystemTime, test} from "bun:test";
import {writeFileSync} from "node:fs";
import {admitBookFormats} from "../../src/library/service";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {bookProviders, bookTorrent} from "../fixtures/book-providers";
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
