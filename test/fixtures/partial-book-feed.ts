import type { JobRow, ReleaseRow } from "../../src/app-types";
import { importReleaseFromPath } from "../../src/library/importer";
import { bookDownloadClient } from "../../src/media/book-torrents";
import type { TorrentClient } from "../../src/media/torrent-client";
import type { TestStores } from "./stores";
import { forBookDownloadClient } from "./inputs";
import { publication } from "./book-publication";

// Construct the pre-existing partial edition between two real acquisition
// attempts. Only the already registered first part can publish here.
export async function publishFirstPart(repo: TestStores, client: TorrentClient, job: JobRow, release: ReleaseRow) {
  const payload = repo.jobs.acquisitionParts.source(job, release.id);
  if (job.type !== "acquire" || job.book_id !== release.book_id || payload?.part !== 0 || !payload.manifestationId)
    throw Error("Expected a multipart acquisition");
  const root = repo.settings.ensureSettings().libraryRoot;
  const active = () => {
    if (repo.jobs.getJobStatus(job.id) !== "queued" || repo.jobs.acquisitionParts.source(job, release.id)?.part !== 0)
      throw Error("First part no longer belongs to the interrupted writer");
  };
  const download = bookDownloadClient(forBookDownloadClient(repo), client, release.id);
  const writer = publication(repo, release, root);
  const asset = () => repo.assets.findAssetByProducer(job.id, 0);
  writer.publishedAsset = asset;
  if (repo.releaseHealth.isOfferBlocked({key:"",infoHash:release.info_hash})) throw Error("Blocked first part");
  const { basePath, selectedPaths } = await download.getImportSource(release.info_hash, active);
  // Write the real first asset into the already reserved edition. No selection
  // or publication is granted to this incomplete recording.
  await importReleaseFromPath(writer, release, basePath, root, {
    producerJobId: job.id, producerPart: 0, manifestationId: payload.manifestationId,
    sequenceInManifestation: 0, selectedPaths, assertActive: active,
  });
}
