import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { JobRow } from "../app-types";
import { crossSeedOffer } from "../media/cross-seed";
import { crossSeedCommandSchema, type CrossSeedScope } from "../media/cross-seed-state";
import type { Access } from "../runtime/store-ports";

const payload = z.object({ operationId: z.uuid() }).strict();

type ReuseTitles = {
  readonly activityReads: Pick<Access<"activityReads">["activityReads"], "tvTitle">;
  readonly catalog: Pick<Access<"catalog">["catalog"], "getBook">;
  readonly tv: Pick<Access<"tv">["tv"], "target" | "availableEpisodeCount">;
  readonly movies: Pick<Access<"movies">["movies"], "target" | "movie">;
};
type IncidentReads = ReuseTitles & Parameters<typeof crossSeedOffer>[0] & Access<"activityReuseFailure"> & {
  readonly crossSeed: Pick<Access<"crossSeed">["crossSeed"], "receipt">;
};

export function reuseItem(repo: ReuseTitles, scope: CrossSeedScope, label: (value: string) => string) {
  let work: string | undefined, href: string | null = null;
  if (scope.media === "tv") {
    const target = repo.tv.target(scope.targetId);
    if (target) {
      work = repo.activityReads.tvTitle(target.entry_id) ?? undefined;
      if (repo.tv.availableEpisodeCount(target.entry_id) > 0) href = `/tv/library/${target.entry_id}`;
    }
  } else if (scope.media === "movie") {
    const target = repo.movies.target(scope.targetId);
    const movie = target ? repo.movies.movie(target.movie_id) : null;
    work = movie?.title;
    if (movie) href = `/movies/${movie.tmdbId}`;
  } else {
    const book = repo.catalog.getBook(scope.targetId);
    work = book?.title;
    if (book) href = `/book/${scope.targetId}`;
  }
  const title = work ? `${label(work)}: cross-seeding` : "Cross-seeding";
  return { title, href };
}

export function describeReuseIncident(repo: IncidentReads, settings: AppSettings, job: JobRow, label: (value: string) => string) {
  if (job.type !== "torrent_reuse" || job.status !== "failed") return null;
  try {
    const { operationId } = payload.parse(JSON.parse(job.payload_json ?? "{}"));
    const receipt = repo.crossSeed.receipt(operationId);
    if (!receipt || receipt.jobId !== job.id || receipt.command.operationId !== operationId) return null;
    const command = crossSeedCommandSchema.parse(receipt.command);
    const { scope } = command;
    const { title, href } = reuseItem(repo, scope, label);
    let failure: ReturnType<Access<"activityReuseFailure">["activityReuseFailure"]> = null;
    try { failure = repo.activityReuseFailure(job.id); } catch { /* Missing evidence cannot establish the failing step. */ }
    if (!failure) return { title, href, detail: null };
    if (failure.stage === "inventory") return { title, href, code: "reuse-local-files",
      detail: "Podible could not finish checking local files for reuse. This only affects seeding on an additional tracker, not the original download. Retry to check the files again. If it fails again, check the library storage." };

    const offer = crossSeedOffer(repo, command);
    const clean = label(offer.provider).trim();
    const provider = /^[\p{L}\p{N}][\p{L}\p{N} _().&+'!-]{0,119}$/u.test(clean) ? clean : null;
    let viaProwlarr = false;
    try {
      const url = new URL(offer.url), base = new URL(settings.prowlarr.url);
      viaProwlarr = url.origin === base.origin && url.pathname.startsWith(base.pathname.replace(/\/+$/, "") + "/");
    } catch { /* No known proxy. */ }
    const status = failure.httpStatus;
    const source = provider ?? "the configured indexer";
    const check = viaProwlarr ? `Check ${source} in Prowlarr and run its Test action before retrying.`
      : `Check ${source}'s status and test its configured indexer connection before retrying.`;
    if (viaProwlarr && status === 429) return { title, href, code: "provider-cooldown",
      detail: `Prowlarr returned HTTP 429 while fetching torrent metadata for ${source}. This can mean an expired cookie or another connection problem, not necessarily a rate limit. Test ${source} in Prowlarr, then retry.` };
    const origin = status === 429 ? " The response does not identify whether the indexer or a proxy blocked the request." : "";
    const detail = status === null ? `Podible could not fetch torrent metadata from ${source}.`
      : `Fetching torrent metadata from ${source} returned HTTP ${status}.`;
    return { title, href, code: status === 429 ? "provider-cooldown" : "reuse-metainfo",
      detail: `${detail}${origin} ${check}` };
  } catch { return null; }
}
