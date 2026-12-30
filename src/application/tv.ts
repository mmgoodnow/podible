import { randomUUID } from "node:crypto";
import type { z } from "zod";
import type { TvCatalogDetails, TvSearchResult } from "../tv/catalog";
import type { tvRequestProgressSchema } from "../tv/request-progress";
import type { tvCatalogEntrySchema } from "../tv/types";
import { coverage } from "./viewer";
import { ApplicationError } from "./error";

type CatalogResult<T> = { value: T } | { failure: { reason: string; message: string } };
type Configured = { configured(): boolean };

export async function searchTv(d: Configured & {
  search(query: string): Promise<CatalogResult<TvSearchResult[]>>;
}, { query }: { query: string }) {
  const configured = d.configured();
  const result = await d.search(query);
  return "failure" in result
    ? { configured: d.configured(), unavailableReason: result.failure.message, results: [] }
    : { configured, unavailableReason: null, results: result.value };
}

export async function tvDetails(d: Configured & {
  visibleShowId(id: number): number | null;
  details(id: number): Promise<CatalogResult<TvCatalogDetails>>;
  published(keys: string[]): Set<string>;
  requested(keys: string[]): { mine: Set<string>; others: Set<string> };
}, { tmdbId }: { tmdbId: number }) {
  const showId = d.visibleShowId(tmdbId);
  const result = await d.details(tmdbId);
  if ("failure" in result)
    return { showId, seasons: [], specials: [], configured: d.configured(), unavailableReason: result.failure.message, series: null };
  const series = result.value;
  const episodes = series.episodeKeysBySeason ?? new Map<number, string[]>();
  const keys = [...new Set([...episodes.values()].flat().concat((series.specials ?? []).map(special => special.episodeKey)))];
  const available = d.published(keys), { mine, others } = d.requested(keys);
  const seasons = [...episodes].map(([number, keys]) => {
    const missing = keys.filter(key => !available.has(key));
    return { number, available: keys.length - missing.length,
      requested: missing.length > 0 && missing.every(key => mine.has(key)) };
  });
  const specials = (series.specials ?? []).map(special => ({ ...special,
    available: available.has(special.episodeKey),
    requested: mine.has(special.episodeKey) || others.has(special.episodeKey) }));
  return { showId, seasons, specials, configured: d.configured(), unavailableReason: series.seasons.find(s => s.unavailableReason)?.unavailableReason ??
    (series.seasons.length ? null : "No canonical TVDB seasons are available for this work."), series };
}

type RequestId = { requestId: number };
type Selection = { tmdbId: number; seasonNumbers?: number[]; specialEpisodeKeys?: string[] };
type Entry = z.output<typeof tvCatalogEntrySchema>;

export type RequestFacts = {
  requestId: number; targetId: number; entryId: number; entry: Entry;
  withdrawn: boolean; evicted: boolean; hasDemand: boolean;
  seasonNumbers?: number[]; specialEpisodeKeys?: string[];
  seasons: number[];
  progress: z.output<typeof tvRequestProgressSchema>;
  acquisitions: { id: number; jobId: number | null; status: string; error: string | null; reason: string }[];
  events: { stage: string; createdAt: string; message?: string }[];
  externalRequestId?: number | null;
};

function requestView(facts: RequestFacts) {
  const { seasons, hasDemand, evicted, acquisitions, events, ...request } = facts;
  return {
    ...request,
    externalRequestId: facts.externalRequestId ?? null,
    ...coverage(request.progress.episodeStates),
    intentionallyAbsent: !hasDemand || evicted,
    seasonNumbers: facts.seasonNumbers ?? seasons,
    specialEpisodeKeys: facts.specialEpisodeKeys ?? [],
    acquisitions: acquisitions.map(row => ({ ...row, decision: null })),
    events: events.map(({ stage, createdAt, message }) => ({ stage, createdAt, message: message ?? `TV acquisition: ${stage}` })),
  };
}
export type RequestView = ReturnType<typeof requestView>;

export async function requestTv(d: {
  requestSelection(input: Selection): Promise<CatalogResult<RequestFacts>>;
}, input: Selection) {
  const result = await d.requestSelection(input);
  if ("failure" in result)
    throw new ApplicationError(-32602, result.failure.message, { error: "tv_catalog_unavailable", reason: result.failure.reason });
  return { request: requestView(result.value) };
}

export function myTvRequests(d: { mine(): RequestFacts[] }) {
  return { requests: d.mine().map(requestView) };
}

type Card = Pick<Entry, "key" | "title" | "year" | "posterUrl" | "tmdbId"> & {
  requestId: number; entryId: number; episodeStates: RequestFacts["progress"]["episodeStates"];
  evicted: boolean; seasons: (number | null)[]; latestStatus: string | null;
};
export function myTvRequestCards(d: { cards(): Card[] }) {
  return { requests: d.cards().map(c => ({
    requestId: c.requestId, entryId: c.entryId,
    entry: { key: c.key, title: c.title, year: c.year, posterUrl: c.posterUrl, tmdbId: c.tmdbId },
    episodeStates: c.episodeStates, ...coverage(c.episodeStates),
    intentionallyAbsent: c.evicted, seasonNumbers: c.seasons.filter((n): n is number => n !== null).sort((a,b) => a-b),
    acquisitions: c.latestStatus === null ? [] : [{ status: c.latestStatus }],
  })) };
}

type Owned<T> = { mine(id: number): T | null };
function owned<T>(d: Owned<T>, id: number) {
  const request = d.mine(id);
  if (!request) throw new ApplicationError(-32003, "TV request not found");
  return request;
}

export function myTvRequest(d: Owned<RequestFacts>, { requestId }: RequestId) {
  return { request: requestView(owned(d, requestId)) };
}

export function withdrawTv(d: Owned<{ withdraw(): void; read(): RequestFacts }>, { requestId }: RequestId) {
  const request = owned(d, requestId);
  request.withdraw();
  return { request: requestView(request.read()) };
}

type Recovery = {
  withdrawn: boolean;
  restoreDemand(): void;
  ensurePresent(reason: string): void;
  admitRecovery(): number | null;
};
export function retryMyTvRequest(d: Owned<Recovery & { read(): RequestFacts }> & {
  transaction(run: () => RequestView): RequestView;
}, { requestId, episodeId }: RequestId & { episodeId?: number }) {
  const request = owned(d, requestId);
  if (request.withdrawn) throw new ApplicationError(-32602, "This request has been withdrawn");
  return { request: d.transaction(() => {
    if (episodeId !== undefined && !request.read().progress.episodeStates.some(e =>
      e.id === episodeId && e.state !== "ready" && e.state !== "upcoming"))
      throw new ApplicationError(-32602, "Only missing, aired episodes in this request can be searched");
    request.restoreDemand();
    request.ensurePresent("User explicitly resumed their TV request");
    const acquisitionId = request.admitRecovery();
    if (episodeId !== undefined && acquisitionId === null)
      throw new ApplicationError(-32602, "Only missing, aired episodes in this request can be searched");
    return requestView(request.read());
  }) };
}

export function tvStatus(d: {
  feed(): { configured: boolean; plexSectionId: string; baselineId: number | null; cursor: string | null };
  latestSync(): { jobId: number; status: string } | null;
}) {
  return { ...d.feed(), lastSync: d.latestSync() };
}

export function listTvRequests(d: { requests(limit: number): RequestFacts[] }, { limit }: { limit: number }) {
  return { items: d.requests(limit).map(requestView) };
}

export function getTvRequest(d: { read(id: number): RequestFacts | null }, { requestId }: RequestId) {
  const request = d.read(requestId);
  if (!request) throw new ApplicationError(-32602, "TV request not found");
  return requestView(request);
}

type Sync = Configured & { enqueue(key: string): number };
function queue(d: Sync) {
  if (!d.configured()) throw new ApplicationError(-32602, "Configure Seerr, Sonarr and the isolated TV library first");
  return { jobId: d.enqueue(`tv-sync:${randomUUID()}`) };
}

export function syncTv(d: Sync) {
  return queue(d);
}

export function backfillTv(d: Sync) {
  return queue(d);
}

export function retryTv(d: {
  request(id: number): Recovery | null;
  transaction(run: () => number): number;
}, { requestId }: RequestId) {
  const request = d.request(requestId);
  if (!request || request.withdrawn) throw new ApplicationError(-32602, "Active TV request not found");
  return { acquisitionId: d.transaction(() => {
    request.restoreDemand();
    request.ensurePresent("Administrator explicitly re-requested TV seasons");
    const acquisitionId = request.admitRecovery();
    if (acquisitionId === null) throw new ApplicationError(-32602, "All aired requested episodes are already available");
    return acquisitionId;
  }) };
}
