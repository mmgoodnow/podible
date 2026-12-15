import type { AssetRow, JobRow } from "../app-types";
import type { BooksRepo } from "../repo";

type Reader = Pick<BooksRepo,"acquisitionParts"|"getJob"> & {
  assets:Pick<BooksRepo["assets"],"getAssetFiles"|"producerForAsset">;
};

// The output, not the latest download of the same release, identifies
// the writer. Only pre-conversion storage lacks ordered reservations.
export function bookPartWriters(repo:Reader, intent:{candidateId:number;bookId:number;parts:number},
  assets:readonly AssetRow[]) {
  const choices = repo.acquisitionParts;
  if (!choices || intent.parts === 1) return {kind:"unmapped"} as const;
  const mismatch = {kind:"mismatch"} as const;
  if (intent.parts !== assets.length) return mismatch;
  const version = "book:" + intent.candidateId;
  const writers:JobRow[] = [];
  const outputs = [];
  for (const [index,asset] of assets.entries()) {
    if (asset.manifestation_id !== intent.candidateId || asset.book_id !== intent.bookId ||
        asset.sequence_in_manifestation !== index || !asset.source_release_id) return mismatch;
    const producer = repo.assets.producerForAsset(asset.id);
    const writer = producer && repo.getJob(producer);
    if (!writer || (writer.type !== "download" && writer.type !== "import") || writer.book_id !== intent.bookId ||
        writer.release_id !== asset.source_release_id) return mismatch;
    writers.push(writer);
    outputs.push({writer:writer.id,release:"book:"+asset.source_release_id,
      files:repo.assets.getAssetFiles(asset.id).map(file => "asset:"+file.id)});
  }
  const choice = choices.proof(version,"delegate",outputs);
  if (choice?.id !== version) return mismatch;
  return {kind:"mapped",writers,choice} as const;
}
