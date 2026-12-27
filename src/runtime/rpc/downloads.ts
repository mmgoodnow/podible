import { downloadBindings } from "./book-inputs";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { downloads } from "../persistence/books";
import type { DownloadView, JobRow } from "../../app-types";
import { getDownload, listDownloads, retryDownload } from "../../application/downloads";
import { bookDownloadClient } from "../../media/book-torrents";
import { downloadsRouter } from "../../rpc/downloads-router";
import { downloadRpcViewSchema } from "../../rpc/schemas";
import { bind, bindPrivate, type RpcServices } from "./binding";
import { jobResult } from "./jobs";

const downloadRow = downloadRpcViewSchema.omit({ fullPseudoProgress: true, downloadProgress: true });

export function bindings(db: Database, jobs: LibraryStore, bookTorrentClient?: RpcServices["bookTorrentClient"]) {
  const source = downloads(db, jobs);
  const inspection = downloadBindings(db);
  const { routes } = downloadsRouter;
  function project(download: DownloadView) {
    const row = downloadRow.parse(download);
    const { info_hash, release_id } = row;
    const inspect = row.current && info_hash ? async () => {
      const client = bookDownloadClient(inspection, bookTorrentClient, release_id);
      const { bytesDone, sizeBytes, downloadBytesPerSecond, seedOnly } = await client.inspect(info_hash);
      return { bytesDone, sizeBytes, downloadBytesPerSecond, seedOnly };
    } : null;
    return { row, inspect };
  }

  return [
    bind(routes.list, listDownloads, () => ({ downloads: () => source.listDownloads().map(project) })),
    bind(routes.get, getDownload, (_, { jobId, contributionId }) => ({
      selected() {
        const row = source.getDownload(jobId, contributionId);
        return row && project(row);
      },
    })),
    bindPrivate(routes.retry, retryDownload, (_, { jobId, contributionId }) => {
      let job: JobRow | null;
      return {
        input: {},
        dependencies: {
          retryCurrentOwner() {
            job = source.retryDownload(jobId, contributionId);
            return job !== null;
          },
        },
        present: () => ({ job: jobResult(job!) }),
      };
    }),
  ];
}
