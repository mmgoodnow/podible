import { expect, test } from "bun:test";
import { hasOtherOwner } from "../../src/db/lifecycle/transfer-links";
import { BookReleases } from "../../src/library/book-releases";
import { BookTorrentsRepo } from "../../src/media/book-torrents";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { bookInventory } from "../fixtures/current-inventory";

test("book storage, custody and release binding follow the registered transfer, not its numeric alias", () => {
  using db = bookInventory();
  const records = new TorrentRecordsRepo(db);
  const books = new BookTorrentsRepo(db);
  const infoHash = "a".repeat(40);
  const clientId = "transmission:" + crypto.randomUUID();
  const registration = records.reserve({clientId, nativeId:infoHash}, {rootId:"books", relativePath:infoHash}, "");
  db.run("UPDATE lifecycle_transfers SET id='opaque' WHERE registration_id=?", [registration.id]);
  db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES(?,?,?)",
    ["torrent:" + registration.id, clientId, "b".repeat(40)]);
  expect(records.byId(registration.id)?.transfer_id).toBe("opaque");
  expect(hasOtherOwner(db, registration.id, "seed")).toBe(false);

  const binding = books.reserve({bookId:7, infoHash, clientId, rootPath:"/books", rootToken:crypto.randomUUID(),
    layout:[{path:"book.mp3",size:42}]});
  expect(binding.transferId).toBe("opaque");
  expect(records.byId(registration.id)?.root_path).toBe("/books");
  expect(hasOtherOwner(db, registration.id, "seed")).toBe(true);

  const release = new BookReleases(db, () => {}).create({bookId:7, infoHash, mediaType:"audio",
    provider:"index", providerGuid:"guid", title:"Title", url:"url"});
  books.attach(infoHash, release.id);
  expect(books.get(infoHash)?.releaseIds).toEqual([release.id]);
  expect(db.query("SELECT transfer_id FROM lifecycle_acquisition_transfers").values()).toEqual([["opaque"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
