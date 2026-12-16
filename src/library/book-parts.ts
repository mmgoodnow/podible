import type { AssetRow, JobRow } from "../app-types";
import type { BooksRepo } from "../repo";
import { bookTransferIntent } from "../media/book-search";

type Reader = Pick<BooksRepo,"acquisitionParts"|"getJob"> & {
  assets:Pick<BooksRepo["assets"],"getAssetFiles"|"producerForAsset"|"editionPublisher">;
  bookReleases:Pick<BooksRepo["bookReleases"],"get">;
};

type Publication = {
  candidateId:number; bookId:number; parts:number; reviewJobId?:number; audioEditionRequestId?:number; manual?:boolean;
  reported?:{releaseId:number; nativeId:string; clientId:string|null};
};

function assigned(choices:Reader["acquisitionParts"], writer:JobRow, intent:Publication, index:number, hash:string) {
  const part = choices ? choices.destination(writer) : legacyPart(writer);
  if (writer.id === intent.reviewJobId) return writer.type === "import" && intent.parts === 1 &&
    part && "userReportedIssue" in part && part.userReportedIssue &&
    intent.reported?.releaseId === writer.release_id && intent.reported.nativeId === hash;
  return part && part.infoHash === hash && part.manifestationId === intent.candidateId &&
    part.sequenceInManifestation === index && part.audioEditionRequestId === intent.audioEditionRequestId &&
    part.repairReviewJobId === intent.reviewJobId;
}

function legacyPart(writer:JobRow) {
  try { return bookTransferIntent.safeParse(JSON.parse(writer.payload_json ?? "{}")).data; }
  catch { return undefined; }
}

// The output, not the latest download of the same release, identifies
// the writer. Only pre-conversion storage lacks ordered reservations.
export function bookPartWriters(repo:Reader, intent:Publication,
  assets:readonly AssetRow[]) {
  const choices = repo.acquisitionParts;
  if (!choices) return {kind:"unmapped"} as const;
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
    const release = repo.bookReleases.get(asset.source_release_id);
    if (!writer || (writer.type !== "download" && writer.type !== "import") || writer.book_id !== intent.bookId ||
        writer.release_id !== asset.source_release_id || !release || !assigned(choices,writer,intent,index,release.info_hash)) return mismatch;
    writers.push(writer);
    outputs.push({writer:writer.id,release:"book:"+asset.source_release_id,nativeId:release.info_hash,
      files:repo.assets.getAssetFiles(asset.id).map(file => "asset:"+file.id)});
  }
  // A report may select another file from a historical, unmanaged release.
  // It must be the reporting job itself, never its replacement download.
  const report = writers[0]?.id === intent.reviewJobId ? intent.reported : undefined;
  const choice = report?.clientId === null ? choices.localOutput(version,outputs[0]!) : choices.proof(version,"delegate",outputs);
  if (choice?.id !== version || (report && "origins" in choice &&
      choice.origins.some(origin => origin.clientId !== report.clientId))) return mismatch;
  const publisher = repo.assets.editionPublisher({
    edition:intent.candidateId, writers:writers.map(writer => writer.id),
    owner:"owner" in choice ? choice.owner : undefined, request:intent.audioEditionRequestId,
    direct:report ? "report" : intent.manual ? "manual" : null,
  });
  return {kind:"mapped",writers,choice:{...choice,publisher}} as const;
}

// A request returning after file commit must follow the actual writers.
// Their status decides whether to resume inspection or only publication.
export function importedBookWriters(repo:BooksRepo, intent:Publication) {
  const assets = repo.assets.listAssetsByManifestation(intent.candidateId);
  if (assets.length !== intent.parts) return;
  const parts = bookPartWriters(repo,intent,assets);
  if (parts.kind === "mapped") return parts.writers;
  if (parts.kind === "mismatch") return;
  const writers:JobRow[] = [];
  for (const [index,asset] of assets.entries()) {
    const release = asset.source_release_id && repo.bookReleases.get(asset.source_release_id);
    if (!release || asset.sequence_in_manifestation !== index) return;
    const writer = repo.listReleaseDownloadJobs(release.id)[0];
    if (!writer || writer.type !== "download" || writer.book_id !== intent.bookId ||
        repo.assets.findAssetByProducer(writer.id)?.id !== asset.id ||
        !assigned(null,writer,intent,index,release.info_hash)) return;
    writers.push(writer);
  }
  return writers;
}
