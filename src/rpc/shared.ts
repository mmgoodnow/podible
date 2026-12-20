import { createHash } from "node:crypto";
import { downloadRemainingBytes } from "../media/download-lifecycle";

import { z } from "zod";

import { hasStoredManifestationTranscriptPayload } from "../library/chapter-analysis";
import { streamExtensionForManifestation } from "../library/media";
import { computeDownloadFraction, pseudoProgressForMediaStatus, pseudoProgressForRelease } from "../library/progress";
import type { Access } from "../runtime/store-ports";
import type { BookDownloadClient } from "../media/book-torrents";
import type { JobRow, LibraryBook, SessionWithUserRow } from "../app-types";
import { distinctReadings, readBookTransfers } from "../runtime/acquisition-transfer";

export type RpcId = string | number | null;

export type RpcRequest = {
  jsonrpc: "2.0";
  id: RpcId;
  method: string;
  params?: Record<string, unknown>;
};

export type RpcErrorPayload = {
  code: number;
  message: string;
  data?: unknown;
};

export type RpcSuccess = {
  jsonrpc: "2.0";
  id: RpcId;
  result: unknown;
};

export type RpcFailure = {
  jsonrpc: "2.0";
  id: RpcId;
  error: RpcErrorPayload;
};

export type RpcAuthLevel = "public" | "user" | "admin";

// Only the transport must satisfy every registered handler.
type DispatchStores = import("./admin-web-router").AdminWebStores
  & import("./agent-router").AgentStores
  & import("./auth-router").AuthStores
  & import("./book-web-router").BookWebStores
  & import("./catalog-router").CatalogStores
  & import("./cross-seed-router").CrossSeedStores
  & import("./downloads-router").DownloadsStores
  & import("./import-router").ImportStores
  & import("./indexer-feeds-router").IndexerFeedsStores
  & import("./issues-router").IssuesStores
  & import("./items-router").ItemsStores
  & import("./jobs-router").JobsStores
  & import("./library-router").LibraryStores
  & import("./movie-dual-write-router").MovieDualWriteStores
  & import("./movie-shadow-router").MovieShadowStores
  & import("./movies-router").MoviesStores
  & import("./notifications-router").NotificationsStores
  & import("./openlibrary-router").OpenLibraryStores
  & import("./recovery-router").RecoveryStores
  & import("./retention-router").RetentionStores
  & import("./search-router").SearchStores
  & import("./settings-router").SettingsStores
  & import("./stewardship-router").StewardshipStores
  & import("./system-router").SystemStores
  & import("./torrent-retirement-router").TorrentRetirementStores
  & import("./transfer-metrics-router").TransferMetricsStores
  & import("./tv-retention-router").TvRetentionStores
  & import("./tv-router").TvStores
  & import("./tv-shadow-router").TvShadowStores
  & Parameters<typeof import("../runtime/acquisition-transfer").transferSamples>[0]
  & Parameters<typeof import("../runtime/acquisition-transfer").canWatchTransfer>[0]
  & { readonly identity: Pick<Access<"identity">["identity"], "getSessionByTokenHash"> };

type PlaybackReads = Parameters<typeof hasStoredManifestationTranscriptPayload>[0] & {
  readonly assets: Pick<Access<"assets">["assets"], "editions" | "getAssetFiles">;
};

export type RpcContext<Repo = DispatchStores> = {
  itemServices?: Pick<import("../media/item-family").ItemServices,"families"> &
    Partial<Pick<import("../media/item-family").ItemServices,"storage"|"discover">> & {client?:{id:string}};
  acquisitionEvents?: import("../runtime/acquisition-events").AcquisitionEvents;
  acquisitionTransmission?: import("./admin-torrents").AdminTransmissionReader;
  bookTorrentClient?: import("../media/torrent-client").TorrentClient;
  movieServices?: import("../movies/operations").MovieServices;
  readonly repo: Repo;
  startTime: number;
  request: Request;
  session: SessionWithUserRow | null;
};

export type LibraryPlaybackAudio = {
  manifestationId: number;
  label: string | null;
  editionNote: string | null;
  streamUrl: string;
  chaptersUrl: string;
  transcriptUrl: string | null;
  mimeType: string;
  durationMs: number | null;
  sizeBytes: number;
};

export type LibraryPlayback = {
  audio: LibraryPlaybackAudio | null;
  audioOptions: LibraryPlaybackAudio[];
  ebook: {
    assetId: number;
    downloadUrl: string;
    mimeType: string;
    sizeBytes: number;
  } | null;
};

export type LibraryBookWithPlayback = LibraryBook & {
  playback: LibraryPlayback;
};

export type RpcDispatchOptions = {
  id?: RpcId;
  readOnly?: boolean;
};

export class RpcError extends Error {
  constructor(
    readonly code: number,
    message: string,
    readonly data?: unknown
  ) {
    super(message);
    this.name = "RpcError";
  }
}

type DownloadProgress = {
  bytesDone: number | null;
  sizeBytes: number | null;
  leftBytes: number | null;
  downRate: number | null;
  fraction: number | null;
  percent: number | null;
};

type Download = ReturnType<Access<"listDownloads">["listDownloads"]>[number];
export type DownloadRpcView = Download & {
  fullPseudoProgress: number;
  downloadProgress?: DownloadProgress;
};

export async function enrichDownload(
  download: Download,
  client: BookDownloadClient | null
): Promise<DownloadRpcView> {
  if (!download.current || download.registration_id === null || !["running","queued"].includes(download.job_status) ||
      download.release_status !== "downloading" || !download.info_hash || !client) {
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status),
    };
  }

  try {
    const state = await client.inspect(download.info_hash);
    if (state.seedOnly) return {...download,fullPseudoProgress:pseudoProgressForRelease(download.release_status)};
    const fraction = computeDownloadFraction({
      bytesDone: state.bytesDone,
      sizeBytes: state.sizeBytes,
      leftBytes: downloadRemainingBytes(state),
    });
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status, fraction),
      downloadProgress: {
        bytesDone: state.bytesDone,
        sizeBytes: state.sizeBytes,
        leftBytes: downloadRemainingBytes(state),
        downRate: state.downloadBytesPerSecond,
        fraction,
        percent: fraction === null ? null : Math.round(fraction * 100),
      },
    };
  } catch {
    return {
      ...download,
      fullPseudoProgress: pseudoProgressForRelease(download.release_status),
    };
  }
}

export function enrichJob(ctx: RpcContext<{ readonly catalog: Pick<Access<"catalog">["catalog"], "getBookRow"> }>, job: JobRow): JobRow {
  if (job.book_id == null) return job;
  const book = ctx.repo.catalog.getBookRow(job.book_id);
  return {
    ...job,
    book_title: book?.title ?? null,
  };
}

function mediaPseudoProgress(status: LibraryBook["audioStatus"] | LibraryBook["ebookStatus"], fraction?: number | null): number {
  if (status === "downloading") {
    return pseudoProgressForRelease("downloading", fraction);
  }
  return pseudoProgressForMediaStatus(status);
}

export async function enrichLibraryBookProgress(
  repo: Parameters<typeof readBookTransfers>[0],
  book: LibraryBook,
  client: BookDownloadClient | null
): Promise<LibraryBook> {
  if (!client || (book.audioStatus !== "downloading" && book.ebookStatus !== "downloading")) return book;
  const parts = await readBookTransfers(repo,book.id,() => client);
  if (!parts) return book;
  const fraction = (media: "audio" | "ebook") => {
    let done = 0, size = 0;
    for (const reading of distinctReadings(parts.filter(({row}) => row.media_type === media))) {
      const {bytesDone,sizeBytes} = reading;
      if (bytesDone === null || sizeBytes === null) return null;
      done += bytesDone;
      size += sizeBytes;
    }
    return size && Number.isSafeInteger(size) ? done / size : null;
  };
  const liveBookProgress =
    (mediaPseudoProgress(book.audioStatus, fraction("audio")) + mediaPseudoProgress(book.ebookStatus, fraction("ebook"))) / 2;


  if (liveBookProgress === book.fullPseudoProgress) {
    return book;
  }
  return {
    ...book,
    fullPseudoProgress: liveBookProgress,
  };
}

function requestOrigin(request: Request): string {
  const url = new URL(request.url);
  const forwardedProto = request.headers.get("x-forwarded-proto");
  const proto = forwardedProto ? forwardedProto.split(",")[0]?.trim() : url.protocol.replace(":", "");
  return `${proto}://${url.host}`;
}

export function buildLibraryPlayback(repo: PlaybackReads, request: Request, bookId: number): LibraryPlayback {
  const origin = requestOrigin(request);
  const { audio: audioChoice, options: audioCandidates, ebookAsset } = repo.assets.editions(bookId);
  const buildAudioOption = (candidate: (typeof audioCandidates)[number]): LibraryPlaybackAudio | null => {
    if (candidate.manifestation.kind !== "audio" || candidate.containers.length === 0) return null;
    const containers = candidate.containers.map((asset) => ({ asset, files: repo.assets.getAssetFiles(asset.id) }));
    const primaryAudio = containers[0]?.asset ?? null;
    if (!primaryAudio) return null;
    return {
      manifestationId: candidate.manifestation.id,
      label: candidate.manifestation.label,
      editionNote: candidate.manifestation.edition_note,
      streamUrl: `${origin}/stream/m/${candidate.manifestation.id}.${streamExtensionForManifestation(containers)}`,
      chaptersUrl: `${origin}/chapters/m/${candidate.manifestation.id}.json`,
      transcriptUrl: hasStoredManifestationTranscriptPayload(repo, candidate.manifestation.id)
        ? `${origin}/transcripts/m/${candidate.manifestation.id}.json`
        : null,
      mimeType: primaryAudio.mime,
      durationMs: candidate.manifestation.duration_ms ?? primaryAudio.duration_ms,
      sizeBytes: candidate.manifestation.total_size || primaryAudio.total_size,
    };
  };
  const audioOptions = audioCandidates.map(buildAudioOption).filter((option): option is LibraryPlaybackAudio => option !== null);
  const audio = audioChoice ? (audioOptions.find((option) => option.manifestationId === audioChoice.manifestation.id) ?? null) : null;

  const ebook = ebookAsset
    ? {
        assetId: ebookAsset.id,
        downloadUrl: `${origin}/ebook/${ebookAsset.id}`,
        mimeType: ebookAsset.mime,
        sizeBytes: ebookAsset.total_size,
      }
    : null;

  return { audio, audioOptions, ebook };
}

export function enrichLibraryBookPlayback(repo: PlaybackReads, request: Request, book: LibraryBook): LibraryBookWithPlayback {
  return {
    ...book,
    playback: buildLibraryPlayback(repo, request, book.id),
  };
}

export function uniqueManualInfoHash(bookId: number, mediaType: "audio" | "ebook", sourcePath: string): string {
  return createHash("sha1")
    .update(`manual:${bookId}:${mediaType}:${sourcePath}:${Date.now()}:${Math.random()}`)
    .digest("hex");
}

const rpcRequestSchema = z
  .object({
    jsonrpc: z.literal("2.0"),
    id: z.union([z.string(), z.number(), z.null()]),
    method: z.string().trim().min(1, "method must be a non-empty string"),
    params: z.record(z.string(), z.unknown()).optional(),
  })
  .strict();

export function parseRequest(raw: unknown): RpcRequest {
  if (Array.isArray(raw)) {
    throw new RpcError(-32600, "Batch requests are not supported");
  }
  const parsed = rpcRequestSchema.safeParse(raw);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new RpcError(-32600, issue?.message || "Invalid Request");
  }
  return {
    jsonrpc: "2.0",
    id: parsed.data.id,
    method: parsed.data.method,
    params: parsed.data.params ?? {},
  };
}
