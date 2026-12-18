import type { ModelProvider } from "@openai/agents-core";

import type { AppSettings } from "../app-types";
import type { BooksRepo } from "../repo";

export type WorkerContext = {
  itemServices?: import("../media/item-family").ItemServices;
  repo: BooksRepo;
  getSettings: () => AppSettings;
  onLog?: (message: string) => void;
  onAcquisitionChange?: () => void;
  shouldStop?: () => boolean;
  /** Override the agent model provider (e.g. a fake for tests). */
  modelProvider?: ModelProvider;
  movieServices?: import("../movies/operations").MovieServices;
  tvServices?: import("../tv/runtime").TvServices;
  tvShadowServices?: import("../tv/shadow").TVShadowServices;
  tvSyncServices?: import("../tv/sync").TvSyncServices;
  tvFeedMatcher?: import("../tv/feed").TvFeedMatcher;
  bookTorrentClient?: import("../media/torrent-client").TorrentClient;
  downloadNetworkAvailable?: () => Promise<boolean>;
  retentionAdapters?: import("../media/retention-policy").RetentionAdapters;
  tvRetentionAdapters?: import("../media/tv-retention").TvRetentionAdapters;
  stewardshipAdapters?: import("../media/torrent-stewardship").StewardshipAdapters;
  transferMetricsAdapters?: import("../media/transfer-metrics-collect").TransferMetricsAdapters;
  crossSeedAdapters?: import("../media/cross-seed").CrossSeedAdapters;
  movieShadowServices?: import("../movies/shadow").MovieShadowServices;
  seerrSource?: import("../movies/seerr").SeerrSource;
  movieFeedMatcher?: import("../movies/agents").MovieFeedMatcher;
  bookFeedMatcher?: import("../library/feed-matcher").BookFeedMatcher;
  indexerFeedMediaSources?: (media: import("../media/indexer-gateway").IndexerMedia) => Promise<import("../media/prowlarr").DiscoveredIndexer[]>;
  indexerFeedSources?: () => Promise<import("../media/prowlarr").DiscoveredIndexer[]>;
  indexerFeedGateway?: Pick<import("../media/indexer-gateway").IndexerGateway, "page">;
  /** In-process resource lanes; sibling steps share execution ownership. */
  maintenance?: ReturnType<typeof import("./maintenance-operation").maintenanceReceipts>;
  activeLocks?: Set<string>;
  recentWorkMatches?: import("../media/feed-identity").RecentWorkMatches;
  syncReceipts?: import("./operation-dispatcher").SyncReceipts;
  feedDecisions?: import("./feed-matching").FeedDecisions;
  assertOperationActive?: () => void;
  deferProvider?: (delayMs: number) => never;
  onPlexChange?: (section: string, wake: () => void) => () => void;
  connectPublisher?: () => void;
  publicationWait?: import("./publication-wait").PublicationWait;
  transferWait?: import("./media-completion").TransferWait;
};

export function assertWorkerActive(ctx?: Pick<WorkerContext, "assertOperationActive">) {
  ctx?.assertOperationActive?.();
}

export function workerLog(ctx: WorkerContext, message: string): void {
  if (ctx.onLog) {
    ctx.onLog(message);
    return;
  }
  console.log(message);
}
