import { z } from "zod";
import type { JobRow } from "../app-types";
import type { Settings, Stores } from "../runtime/capabilities";
import { assertActive, type Lease } from "@podible/application/capabilities";
import {
  SeerrClient,
  seerrInstance,
  approvedSeerrMovie,
  type SeerrSource,
  type SeerrRequest,
} from "./seerr";
import { seerrDemand } from "../media/seerr";

export const dualWritePayloadSchema = z
  .object({
    backfillRequestIds: z
      .array(z.number().int().positive())
      .min(1)
      .max(5)
      .optional(),
  })
  .strict();
export async function syncSeerrRequests(
  ctx: Stores<"movieSeerr" | "transaction" | "identity" | "movies" | "admit"> &
    Settings<"movies"> & Lease & { seerrSource?: SeerrSource },
  job: JobRow,
  source: SeerrSource = ctx.seerrSource ??
    new SeerrClient(ctx.getSettings().movies.seerr),
) {
  const config = ctx.getSettings().movies.seerr;
  if (!config.url) throw new Error("Configure the Seerr request feed URL");
  const instance = seerrInstance(config.url);
  const input = dualWritePayloadSchema.parse(
    JSON.parse(job.payload_json ?? "{}"),
  );
  const qualityPolicy = ctx.getSettings().movies.qualityPolicy;
  const active = () => {
    assertActive(ctx);
    if (instance !== seerrInstance(ctx.getSettings().movies.seerr.url))
      throw new Error("Seerr connection changed; start a new sync");
  };
  active();
  let feed = ctx.repo.movieSeerr.feed(instance);
  if (!feed) {
    const latest = await source.latest();
    active();
    feed = ctx.repo.movieSeerr.start(
      instance,
      latest?.id ?? 0,
      latest
        ? new Date(latest.createdAt).toISOString()
        : new Date().toISOString(),
    );
  }
  const importRequest = async (request: SeerrRequest) => {
    active();
    if (!approvedSeerrMovie(request)) return;
    if (ctx.repo.movieSeerr.origin(instance, request.id)) return;
    const movie = await source.movie(request.media.tmdbId);
    if (movie.tmdbId !== request.media.tmdbId)
      throw new Error("Seerr returned a different movie identity");
    ctx.repo.transaction(() => {
      active();
      if (ctx.repo.movieSeerr.origin(instance, request.id)) return;
      const {user,policy} = seerrDemand(ctx.repo.identity,instance,request,qualityPolicy);
      const native = ctx.repo.movies.request(user.id, movie, policy,{instance,externalRequestId:request.id});
      ctx.repo.movieSeerr.attach(instance, request, native.requestId);
      ctx.repo.admit({kind:"movie",targetId:native.targetId,requestId:native.requestId,reason:"initial"});
    });
  };
  if (input.backfillRequestIds) {
    const requests: SeerrRequest[] = [];
    // Validate the complete explicit batch before starting any acquisition.
    for (const id of [...new Set(input.backfillRequestIds)]) {
      const request = await source.request(id);
      if (request.id !== id || !approvedSeerrMovie(request))
        throw new Error(`Seerr request ${id} is not an approved movie`);
      requests.push(request);
    }
    for (const request of requests) await importRequest(request);
  } else {
    const changes = await source.changes(feed.cursor);
    for (const request of changes.requests)
      if (request.id > feed.baselineId) await importRequest(request);
    active();
    ctx.repo.movieSeerr.advance(instance, changes.through);
  }
  return "done" as const;
}
