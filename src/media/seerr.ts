import { seerrBaseUrl, type AppSettings } from "@podible/application/settings-schema";
import { z } from "zod";
import { createHash } from "node:crypto";

export const seerrTimestamp = z.string().datetime({ offset: true });
export const seerrRequestSchema = z.object({
  id: z.number().int().positive(),
  status: z.number().int().min(1).max(5),
  type: z.enum(["movie", "tv"]),
  is4k: z.boolean(),
  createdAt: seerrTimestamp,
  updatedAt: seerrTimestamp,
  media: z.object({ tmdbId: z.number().int().positive() }),
  requestedBy: z.object({
    id: z.number().int().positive(),
    plexId: z.number().int().nonnegative().nullable().optional(),
    displayName: z.string().nullable().optional(),
    username: z.string().nullable().optional(),
  }),
});
export type SeerrRequest = z.infer<typeof seerrRequestSchema>;

export function seerrDemand(identity: {
  find(provider: "local" | "plex", principal: string): number | undefined;
  registerLocal(principal: string, username: string): number;
}, instance: string,
  request: Pick<SeerrRequest,"requestedBy"|"is4k">, base: AppSettings["movies"]["qualityPolicy"]) {
  const actor = request.requestedBy;
  const principal = `seerr:${instance}:${actor.id}`;
  // A Seerr identity never grants a login or a Plex session.
  const userId = (actor.plexId ? identity.find("plex", String(actor.plexId)) : null)
    ?? identity.find("local", principal)
    ?? identity.registerLocal(principal, `Seerr: ${actor.displayName ?? actor.username ?? actor.id}`);
  const ultra = base.tiers.filter(tier => tier.resolution === 2160);
  const policy = request.is4k ? {...base,tiers:ultra.length ? ultra : base.tiers
    .filter((tier,index,tiers) => tiers.findIndex(t => t.source === tier.source) === index)
    .map(tier => ({...tier,resolution:2160 as const}))} : base;
  return { userId, policy };
}
export function seerrInstance(url: string) {
  return createHash("sha256")
    .update(seerrBaseUrl(url).href)
    .digest("hex")
    .slice(0, 20);
}
