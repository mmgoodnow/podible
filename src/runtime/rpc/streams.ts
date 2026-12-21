import { acquisitionStreams } from "../../application/acquisition-streams";
import type { SessionWithUserRow } from "../../app-types";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { readTvClaims } from "../../db/lifecycle/publication-reads";
import { identity as accounts, settings } from "../persistence/accounts";
import { catalog as books } from "../persistence/books";
import { movies as film, tv as shows } from "../persistence/video";
import { downloadBindings } from "./book-inputs";
import { canWatchTransfer, transferSamples } from "../acquisition-transfer";
import { transferScope, type AcquisitionTransferScope } from "../acquisition-transfer-contracts";
import type { RpcServices } from "./binding";
import { rpcInvoker } from "./invoker";
import { viewerIdentity } from "./viewer";

type WatchReads = Parameters<typeof canWatchTransfer>[0];
export function bindWatchReads(db: Database, jobs: JobStore): WatchReads {
  const catalog = books(db, jobs);
  const movies = film(db);
  const tv = shows(db);
  return {
    catalog: { getBookRow: catalog.getBookRow.bind(catalog), claims: catalog.claims.bind(catalog) },
    movies: { requestById: movies.requestById.bind(movies) },
    tv: { showRequests: tv.showRequests.bind(tv) },
  };
}

// transferSamples coalesces concurrent provider reads by the identity of this binding.
type SampleReads = Parameters<typeof transferSamples>[0];
function bindSampleReads(db: Database, jobs: JobStore): SampleReads {
  const config = settings(db);
  const movies = film(db);
  const tv = shows(db);
  return {
    ...downloadBindings(db),
    activeBookDownloads: jobs.activeBookDownloads.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    getJobStatuses: jobs.getJobStatuses.bind(jobs),
    readSettings: config.readSettings.bind(config),
    movies: { requestById: movies.requestById.bind(movies), latestAcquisition: movies.latestAcquisition.bind(movies),
      latestTransferStage: movies.latestTransferStage.bind(movies), downloads: movies.downloads.bind(movies) },
    tv: { showDownloadingAcquisitions: tv.showDownloadingAcquisitions.bind(tv), downloadBindings: tv.downloadBindings.bind(tv) },
  };
}

export function bindStreams(db: Database, jobs: JobStore, acquisitionEvents?: RpcServices["acquisitionEvents"],
  acquisitionTransmission?: RpcServices["acquisitionTransmission"], bookTorrentClient?: RpcServices["bookTorrentClient"],
  itemServices?: RpcServices["itemServices"]) {
  const grants = bindWatchReads(db, jobs);
  const reads = bindSampleReads(db, jobs);
  const identity = accounts(db);

  // Pin the original identity, never the request or a renewable session row.
  function watchSession({ id, user_id, token_hash, kind, is_admin }: SessionWithUserRow) {
    return () => {
      const row = identity.getSessionByTokenHash(token_hash);
      return !!row && row.id === id && row.user_id === user_id && row.kind === kind && row.is_admin === is_admin &&
        (row.expires_at === null || Date.parse(row.expires_at) > Date.now());
    };
  }

  return {
    changes(session: SessionWithUserRow, signal: AbortSignal) {
      const signedIn = watchSession(session);
      return rpcInvoker.invoke("acquisition.changes", acquisitionStreams.changes, {
        signedIn,
        changes: acquisitionEvents && (revoked => acquisitionEvents.changes(AbortSignal.any([signal, revoked]))),
      }, undefined, session.user_id);
    },
    transfer(session: SessionWithUserRow, raw: AcquisitionTransferScope, signal: AbortSignal) {
      const scope = Object.freeze(transferScope.parse(raw));
      const signedIn = watchSession(session);
      const userId = session.user_id;
      const canWatch = () => canWatchTransfer(grants, userId, scope);
      // A TV scope is a show, not a request. Never reuse another viewer's
      // cached aggregate, even when both have a grant for this show.
      const scoped = scope.media !== "tv" ? reads : {
        ...reads,
        tv: {
          ...reads.tv,
          showDownloadingAcquisitions(entryId: number) {
            const mine = new Set<number>();
            for (const items of readTvClaims(db, { entryId, userId }, viewerIdentity(itemServices, "tv")).values())
              for (const item of items)
                if (item.version_id === null && item.attempt_id !== null) mine.add(item.attempt_id);
            return reads.tv.showDownloadingAcquisitions(entryId).filter(row => mine.has(row.id));
          },
        },
      };
      // An operation cannot replace the sampler's checks before and after shared IO.
      const authorized = () => signedIn() && canWatch();
      return rpcInvoker.invoke("acquisition.transfer", acquisitionStreams.transfer, {
        signedIn, canWatch,
        samples: () => transferSamples(scoped, scope, authorized, signal, acquisitionTransmission, bookTorrentClient),
      }, scope, userId);
    },
  };
}
