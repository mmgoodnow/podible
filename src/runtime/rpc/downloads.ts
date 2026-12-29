import { readBookTransfers } from "../acquisition-transfer";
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
  const transfers = {...inspection,activeBookDownloads:jobs.activeBookDownloads.bind(jobs)};
  const clientFor = (id:number) => bookDownloadClient(inspection, bookTorrentClient, id);
  function project(download: DownloadView, snapshots=new Map<number, ReturnType<typeof readBookTransfers>>()) {
    const row = downloadRow.parse(download);
    const { info_hash, release_id } = row;
    const inspect = row.current && info_hash ? async () => {
      if (row.job_type==="acquisition" && !snapshots.has(row.job_id))
        snapshots.set(row.job_id,readBookTransfers(transfers,[row.job_id],clientFor));
      const snapshot = row.job_type==="acquisition"
        ? (await snapshots.get(row.job_id))?.find(p=>p.row.release_id===release_id && p.row.registration_id===row.registration_id)?.snapshot
        : await clientFor(release_id).inspect(info_hash);
      if (!snapshot) throw Error("Transfer no longer current");
      const { bytesDone, sizeBytes, downloadBytesPerSecond, seedOnly } = snapshot;
      return { bytesDone, sizeBytes, downloadBytesPerSecond, seedOnly };
    } : null;
    return { row, inspect };
  }

  return [
    bind(routes.list, listDownloads, () => ({ downloads() {
      const snapshots = new Map<number, ReturnType<typeof readBookTransfers>>();
      return source.listDownloads().map(row=>project(row,snapshots));
    } })),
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
