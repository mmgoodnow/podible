import type { FeedMatchers } from "../media/reuse-matching";

import type { Lease, LogSink } from "@podible/application/capabilities";
import type { MaintenanceReceipts, Stores, Settings } from "../runtime/capabilities";
import type { StoreKey } from "../runtime/store-ports";

export type WorkerTask<K extends StoreKey> = WorkerServices & Stores<K>;

export type WorkerServices = Settings & Lease & LogSink & FeedMatchers & {
  itemServices?: import("../media/item-family").ItemServices;
  onAcquisitionChange?: () => void;
  shouldStop?: () => boolean;
  movieServices?: import("../movies/operations").MovieServices;
  tvServices?: import("../tv/runtime").TvServices;
  tvShadowServices?: import("../tv/shadow").TVShadowServices;
  tvSyncServices?: import("../tv/sync").TvSyncServices;
  bookTorrentClient?: import("../media/torrent-client").TorrentClient;
  downloadNetworkAvailable?: () => Promise<boolean>;
  retentionAdapters?: import("../media/retention-policy").RetentionAdapters;
  tvRetentionAdapters?: import("../media/tv-retention").TvRetentionAdapters;
  stewardshipAdapters?: import("../media/torrent-stewardship").StewardshipAdapters;
  transferMetricsAdapters?: import("../media/transfer-metrics-collect").TransferMetricsAdapters;
  crossSeedAdapters?: import("../media/cross-seed").CrossSeedAdapters;
  movieShadowServices?: import("../movies/shadow").MovieShadowServices;
  seerrSource?: import("../movies/seerr").SeerrSource;
  indexerFeedMediaSources?: (media: import("../media/indexer-gateway").IndexerMedia) => Promise<import("../media/prowlarr").DiscoveredIndexer[]>;
  indexerFeedSources?: () => Promise<import("../media/prowlarr").DiscoveredIndexer[]>;
  indexerFeedGateway?: Pick<import("../media/indexer-gateway").IndexerGateway, "page">;
  maintenance?: MaintenanceReceipts;
  activeLocks?: Set<string>;
  syncReceipts?: import("./operation-dispatcher").SyncReceipts;
  deferProvider?: (delayMs: number) => never;
  onPlexChange?: (section: string, wake: () => void) => () => void;
  connectPublisher?: () => void;
  publicationWait?: import("./publication-wait").PublicationWait;
  transferWait?: import("./transfer-wait").TransferWait;
};

/** Scheduler entry only. Each dispatched task declares its own stores. */
export type WorkerContext = WorkerTask<"notifications" | "catalog" | "tv" | "movies" | "retention" | "trackerAnnounces"> & {
  readonly repo: Parameters<typeof import("./operation-runtime").createOperationRuntime>[0]["repo"]
    & Parameters<typeof import("./dispatcher").processJob>[0]["repo"]
    & Parameters<typeof import("./operations").startOperationWorker>[0]["repo"]
    & Parameters<typeof import("./periodic").queuePeriodicJob>[0]
    & Parameters<typeof import("../media/torrent-stewardship").hasTorrentStewardshipBindings>[0];
};
