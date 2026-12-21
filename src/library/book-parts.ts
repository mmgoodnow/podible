import type { AssetRow, JobRow } from "../app-types";
import type { AcquisitionParts } from "../db/lifecycle/parts";
import type { BookAssets } from "./book-assets";
import type { BookReleases } from "./book-releases";

type Reader = {
  getJob(id:number): JobRow | null;
  acquisitionParts: Pick<AcquisitionParts,"destination" | "source" | "localOutput" | "proof">;
  assets:Pick<BookAssets,"getAssetFiles"|"producerForAsset"|"editionPublisher">;
  bookReleases:Pick<BookReleases,"get">;
};

type Publication = {
  candidateId:number; bookId:number; parts:number; reviewJobId?:number; audioEditionRequestId?:number; manual?:boolean;
  reported?:{releaseId:number; nativeId:string; clientId:string|null};
};

function assigned(part:NonNullable<ReturnType<Reader["acquisitionParts"]["destination"]>>,
  writer:JobRow, intent:Publication, index:number, hash:string) {
  if (writer.id === intent.reviewJobId) return writer.type === "import" && intent.parts === 1 &&
    part.userReportedIssue &&
    intent.reported?.releaseId === writer.release_id && intent.reported.nativeId === hash;
  return part.infoHash === hash && part.manifestationId === intent.candidateId &&
    part.sequenceInManifestation === index && part.audioEditionRequestId === intent.audioEditionRequestId &&
    part.repairReviewJobId === intent.reviewJobId;
}

// The output, not the latest download of the same release, identifies
// the writer.
export function bookPartWriters(repo:Reader, intent:Publication,
  assets:readonly AssetRow[]) {
  const choices = repo.acquisitionParts;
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
    if (!writer || (writer.type !== "download" && writer.type !== "import" && writer.type !== "acquire") || writer.book_id !== intent.bookId ||
        !release) return mismatch;
    const grant = writer.type === "acquire" ? choices.source(writer,release.id) : choices.destination(writer);
    if (!grant || grant.releaseId !== release.id || !assigned(grant,writer,intent,index,release.info_hash)) return mismatch;
    writers.push(writer);
    outputs.push({writer:writer.id,transfer:grant.transfer,
      release:"book:"+asset.source_release_id,nativeId:release.info_hash,
      files:repo.assets.getAssetFiles(asset.id).map(file => "asset:"+file.id)});
  }
  // A report may select another file from a historical, unmanaged release.
  // It must be the reporting job itself, never its replacement download.
  const report = writers[0]?.id === intent.reviewJobId ? intent.reported : undefined;
  const choice = report?.clientId === null ? choices.localOutput(version,outputs[0]!) : choices.proof(version,outputs);
  if (choice?.id !== version || (report && "origins" in choice &&
      choice.origins.some(origin => origin.clientId !== report.clientId))) return mismatch;
  const publisher = repo.assets.editionPublisher({
    edition:intent.candidateId, writers:writers.map(writer => writer.id),
    owner:"owner" in choice ? choice.owner : undefined, request:intent.audioEditionRequestId,
    direct:report ? "report" : intent.manual && writers[0]?.type !== "acquire" ? "manual" : null,
  });
  return {kind:"mapped",writers,choice:{...choice,publisher}} as const;
}

// A request returning after file commit must follow the actual writers.
// Their status decides whether to resume inspection or only publication.
export function importedBookWriters(repo:Reader & {assets:Pick<BookAssets,"listAssetsByManifestation">}, intent:Publication) {
  const assets = repo.assets.listAssetsByManifestation(intent.candidateId);
  if (assets.length !== intent.parts) return;
  const parts = bookPartWriters(repo,intent,assets);
  if (parts.kind === "mapped") return parts.writers;
}
