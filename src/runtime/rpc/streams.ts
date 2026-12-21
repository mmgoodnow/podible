import { acquisitionStreams } from "../../application/acquisition-streams";
import type { SessionWithUserRow } from "../../app-types";
import type { IdentityStore } from "../../db/identity-store";
import { canWatchTransfer, transferSamples } from "../acquisition-transfer";
import { transferScope, type AcquisitionTransferScope } from "../acquisition-transfer-contracts";
import type { RpcServices } from "./binding";
import { rpcInvoker } from "./invoker";

type WatchReads = Parameters<typeof canWatchTransfer>[0];
function bindWatchReads({ catalog, movies, tv }: WatchReads): WatchReads {
  return {
    catalog: { getBookRow: catalog.getBookRow.bind(catalog), claims: catalog.claims.bind(catalog) },
    movies: { requestById: movies.requestById.bind(movies) },
    tv: { publishedEpisodeIds: tv.publishedEpisodeIds.bind(tv), showRequests: tv.showRequests.bind(tv) },
  };
}

// transferSamples coalesces concurrent provider reads by the identity of this binding.
type SampleReads = Parameters<typeof transferSamples>[0];
function bindSampleReads(store: SampleReads): SampleReads {
  const { bookReleases, bookTorrents, releaseHealth, movies, tv } = store;
  return {
    activeBookDownloads: store.activeBookDownloads.bind(store),
    getJobStatus: store.getJobStatus.bind(store),
    getJobStatuses: store.getJobStatuses.bind(store),
    readSettings: store.readSettings.bind(store),
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents), members: bookTorrents.members.bind(bookTorrents) },
    releaseHealth: { assertEligible: releaseHealth.assertEligible.bind(releaseHealth) },
    movies: { requestById: movies.requestById.bind(movies), latestAcquisition: movies.latestAcquisition.bind(movies),
      latestTransferStage: movies.latestTransferStage.bind(movies), downloads: movies.downloads.bind(movies) },
    tv: { showDownloadingAcquisitions: tv.showDownloadingAcquisitions.bind(tv), downloadBindings: tv.downloadBindings.bind(tv) },
  };
}

type Sources = WatchReads & SampleReads & { identity: Pick<IdentityStore, "getSessionByTokenHash"> };

export function bindStreams(source: Sources, services: RpcServices) {
  const grants = bindWatchReads(source);
  const reads = bindSampleReads(source);
  const { identity } = source;
  const { acquisitionEvents, acquisitionTransmission, bookTorrentClient } = services;

  // Pin the original identity, never the request or a renewable session row.
  function watchSession({ id, user_id, token_hash }: SessionWithUserRow) {
    return () => {
      const row = identity.getSessionByTokenHash(token_hash);
      return !!row && row.id === id && row.user_id === user_id &&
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
      // An operation cannot replace the sampler's checks before and after shared IO.
      const authorized = () => signedIn() && canWatch();
      return rpcInvoker.invoke("acquisition.transfer", acquisitionStreams.transfer, {
        signedIn, canWatch,
        samples: () => transferSamples(reads, scope, authorized, signal, acquisitionTransmission, bookTorrentClient),
      }, scope, userId);
    },
  };
}
