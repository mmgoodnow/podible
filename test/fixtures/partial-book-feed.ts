import { RejectedRelease } from "@podible/engine/acquisition";
import type { JobRow, ReleaseRow } from "../../src/app-types";
import { importReleaseFromPath, prepareBookImport } from "../../src/library/importer";
import { bookManualSelectionKey, finalizeBookUpgrade } from "../../src/library/quality-state";
import { bookDownloadClient } from "../../src/media/book-torrents";
import type { TorrentClient } from "../../src/media/torrent-client";
import type { TestStores } from "./stores";
import { forBookDownloadClient, forFinalizeBookUpgrade } from "./inputs";
import { bookImportStages, importRelease } from "../../src/worker/imports";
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
  const key = bookManualSelectionKey(release.book_id, release.media_type);
  const stages = bookImportStages({
    active, asset, log() {},
    blocked: hash => repo.releaseHealth.isOfferBlocked({key:"",infoHash:hash}),
    clientId: hash => repo.bookTorrents.get(hash)?.client_id ?? null,
    download: (id, hash) => {
      if (id !== release.id || hash !== release.info_hash) throw Error("Wrong first part");
      return download.getImportSource(hash, active);
    },
    prepare: async (expected, path, options) => {
      active();
      if (!path || expected.id !== release.id || options.producerJobId !== job.id || options.producerPart !== 0)
        throw Error("Wrong first part producer");
      const prepared = await prepareBookImport({catalog: writer.catalog}, release, path, root, options);
      return async () => (await importReleaseFromPath(writer, release, prepared, root, options)).assetId;
    },
    imported: id => id === release.id && repo.bookReleases.get(id)?.status === "imported",
    finish: id => finalizeBookUpgrade({
      ...forFinalizeBookUpgrade(repo),
      catalog: writer.catalog,
      getJsonState<T>(requested: string) {
        if (requested !== key) throw Error("Wrong edition choice");
        return repo.settings.getJsonState<T>(key);
      },
    }, async () => { throw Error("Incomplete editions must not be reviewed"); }, id, active),
  }, {id: job.id, type: job.type});
  const inspected = await stages.inspect({release: importRelease(release), payload});
  if (inspected instanceof RejectedRelease) throw inspected;
  const version = await stages.claim(inspected);
  if (version === "done" || version instanceof RejectedRelease) throw Error("Missing first part");
  await stages.publish(version);
}
