import { BookVersions } from "../../src/db/lifecycle/book-versions";
import { historicalBookDispatch } from "./historical-reuse";
import { forBookViewEntries, forScheduleBookCopies } from "./inputs";
import type { TestStores } from "./stores";
import type { importReleaseFromPath } from "../../src/library/importer";
import { reconcileBookView } from "../../src/library/book-storage";
import type { ReleaseRow } from "../../src/app-types";

// Direct importer tests use an import key instead of a running job. Job tests
// use tickJob so the production selector supplies the actual writer binding.
export function publication(repo:TestStores, release:ReleaseRow, root:string):Parameters<typeof importReleaseFromPath>[0] {
  return {
    transaction:write=>repo.jobs.transaction(write),
    catalog:{getBookRow:id=>repo.catalog.getBookRow(id)},
    bookReleases:{get:id=>repo.bookReleases.get(id)},
    assets:{
      getAssetFiles:id=>repo.assets.getAssetFiles(id),
      addAsset:input=>repo.assets.addAsset(input),
      addManifestation:input=>repo.assets.addManifestation(input),
      promoteLocal:(...args)=>repo.assets.promoteLocal(...args),
    },
    publishedAsset:({importKey})=>importKey ? repo.assets.findAssetByImportKey(importKey) : null,
    updateMetadata:changes=>{ repo.catalog.updateBookMetadata(release.book_id,changes); },
    imported:id=>{ repo.bookReleases.setStatus(id,"imported"); },
    approveCopies:()=>{historicalBookDispatch(forScheduleBookCopies(repo),release);},
    reconcileView:async asset=>{await reconcileBookView(forBookViewEntries(repo),root,undefined,asset);},
  };
}

// Arrange legacy scores for read-side and withdrawal tests. This does not
// choose a successor. The publication store decides what remains visible.
export function storedEditionScore(repo: import("../../src/library/book-assets").BookAssets, id: number, score: number) {
  const db = repo["db"];
  db.transaction(() => {
    db.run("UPDATE manifestation_keys SET preferred_score=? WHERE id=?", [score, id]);
    new BookVersions(db).refresh(repo.getManifestation(id)!);
  })();
}
