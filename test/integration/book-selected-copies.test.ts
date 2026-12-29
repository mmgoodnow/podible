import { forQueueBookSelection } from "../fixtures/inputs";
import { queueBookSelection, readBookSelection } from "../../src/media/book-selection";
import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { selectionPin } from "../../src/runtime/persistence/engine-request";
import { BookAssets } from "../../src/library/book-assets";
import type { TorznabResult } from "../../src/media/indexer-gateway";

test.each(["part","media","primary media","URL","hash","size","inbox","alternative","second part","order"])(
  "mismatched %s evidence is rejected before torrent addition", mismatch => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
  const result = (suffix: string, seeders = 10): TorznabResult => ({ title: `Dune Frank Herbert ${suffix} [PDF]`,
    mediaType: "ebook", provider: "fixture", guid: suffix, url: `https://fixture.invalid/${suffix}`,
    sizeBytes: 10, infoHash: null, seeders, leechers: 0, raw: {} });
  const primary = result("primary"), copy = result("copy", 9);
  const bookId = book.id, item = "ebook:" + bookId;
  const current = repo.assets.addManifestation({bookId, kind:"ebook"});
  repo.assets.addAsset({bookId, manifestationId:current.id, kind:"single", mime:"application/pdf",
    totalSize:10, files:[{path:"current.pdf",start:0,end:9,size:10,durationMs:0}]});
  using allocate = spyOn(BookAssets.prototype,"ensureManifestation");
  const second = result("second");
  const releases = [releaseOfferFromResult(primary).key, releaseOfferFromResult(second).key] as const;
  const { acquisitionId } = queueBookSelection(forQueueBookSelection(repo), {
    bookId: book.id, mediaType: "ebook", parts: [primary, second],
  });
  const { id } = db.query<{id:string}, [string]>(
    "SELECT decision_json->>'$.fixedSelection' AS id FROM lifecycle_acquisitions WHERE id=?").get(acquisitionId)!;
  const plan = readBookSelection(repo, id, bookId, "ebook");
  expect(plan.selection.parts.map(p => p.guid)).toEqual(["primary","second"]);
  // The new grant binds the ordered releases. Playback still belongs to
  // the prior edition until the selected files are verified and published.
  expect(selectionPin(db, item)).toEqual({pin:{kind:"ordered", id, releases}});
  const playing = () => repo.assets.editions(bookId).ebook?.manifestation.id;
  expect(playing()).toBe(current.id);
  // A saved choice authorizes exactly those parts, in that order. It
  // cannot acquire extra copy or inbox associations after admission.
  const parts = plan.selection.parts, first = parts[0]!;
  switch (mismatch) {
    case "part": first.guid = "wrong-part"; break;
    case "media": Object.assign(plan.selection, {matchingCopies:[[{...copy,mediaType:"audio"}],[]]}); break;
    case "primary media": first.mediaType = "audio"; break;
    case "URL": first.url = copy.url; break;
    case "hash": first.infoHash = "a".repeat(40); break;
    case "size": first.sizeBytes = 11; break;
    case "inbox": Object.assign(first, {inboxId: 7}); break;
    case "alternative": Object.assign(plan.selection, {matchingCopies:[[result("unreviewed")],[]]}); break;
    case "second part": parts[1]!.title = "Another book"; break;
    case "order": parts.reverse(); break;
  }
  db.run("UPDATE lifecycle_rankings SET plan_json=? WHERE ranking_id=?", [JSON.stringify(plan), id]);
  expect(() => selectionPin(db, item)).toThrow("Book selection changed");
  expect(playing()).toBe(current.id);
  expect(db.query("SELECT id FROM lifecycle_engine_events WHERE acquisition_id=?").values(acquisitionId)).toEqual([]);
  expect(allocate).not.toHaveBeenCalled();
  expect(repo.assets.listManifestationsByBook(bookId).map(m => m.id)).toEqual([current.id]);
  expect(repo.bookReleases.forBook(book.id)).toHaveLength(0);
  expect(db.query("SELECT id FROM lifecycle_transfers").all()).toEqual([]);
});
