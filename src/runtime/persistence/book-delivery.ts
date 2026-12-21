import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import { verifiedBookEditions } from "../../db/lifecycle/book-editions";
import type { BookAssets } from "../../library/book-assets";

export function bookDelivery(db: Database, files: BookAssets, binding: () => FamilyIdentity<"book">) {
  const editions = (ids: readonly number[]) => verifiedBookEditions(db, binding(), ids);
  const options = (id: number) => editions([id]).get(id)!.options;
  const getAssetFiles = files.getAssetFiles.bind(files);

  // An issued URL pins an edition, not the current default. Resolve its files
  // in the same read snapshot that verifies the requested version.
  const recording = db.transaction((id: number) => {
    const row = files.getManifestation(id);
    if (row?.kind !== "audio") return null;
    const choice = options(row.book_id).find(option => option.manifestation.id === id);
    if (!choice) return null;
    return {
      manifestation: choice.manifestation,
      containers: choice.containers.map(asset => ({ asset, files: getAssetFiles(asset.id) })),
    };
  });
  const ebook = db.transaction((id: number) => {
    const row = files.getAsset(id);
    if (!row?.manifestation_id) return null;
    const choice = options(row.book_id).find(({ manifestation }) =>
      manifestation.id === row.manifestation_id && manifestation.kind === "ebook");
    const asset = choice?.containers.find(container => container.id === id);
    return asset ? { asset, files: getAssetFiles(id) } : null;
  });
  const listAssetsByBook = db.transaction((bookId: number) => {
    const visible = new Set(options(bookId).flatMap(option => option.containers.map(asset => asset.id)));
    return files.listAssetsByBook(bookId).filter(asset => visible.has(asset.id));
  });
  return { editions, getAssetFiles, recording, ebook, listAssetsByBook };
}
