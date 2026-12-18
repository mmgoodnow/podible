import { z } from "zod";
import { createHash } from "node:crypto";
import type { BooksRepo } from "../repo";
import type { AppSettings } from "../app-types";

export function seerrBaseUrl(url: string): URL {
  try {
    const base = new URL(url.replace(/\/+$/, "") + "/");
    if (
      !["http:", "https:"].includes(base.protocol) ||
      base.username ||
      base.password ||
      base.search ||
      base.hash
    )
      throw new Error();
    return base;
  } catch {
    throw new Error(
      "Configure a valid Seerr URL without embedded credentials or query parameters",
    );
  }
}
export const seerrSettingsSchema = z
  .object({
    url: z
      .string()
      .refine((value) => {
        if (!value) return true;
        try {
          seerrBaseUrl(value);
          return true;
        } catch {
          return false;
        }
      }, "Invalid Seerr URL")
      .default(""),
    apiKey: z.string().default(""),
    pollIntervalMinutes: z.number().int().min(1).max(60).default(1),
  })
  .strict();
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

export function seerrDemand(identity: BooksRepo["identity"], instance: string,
  request: Pick<SeerrRequest,"requestedBy"|"is4k">, base: AppSettings["movies"]["qualityPolicy"]) {
  const actor = request.requestedBy;
  const principal = `seerr:${instance}:${actor.id}`;
  // A Seerr identity never grants a login or a Plex session.
  const user = (actor.plexId ? identity.listUsers("plex").find(u => u.provider_user_id === String(actor.plexId)) : null)
    ?? identity.listUsers("local").find(u => u.provider_user_id === principal)
    ?? identity.upsertUser({provider:"local",providerUserId:principal,
      username:`Seerr: ${actor.displayName ?? actor.username ?? actor.id}`,isAdmin:false});
  const ultra = base.tiers.filter(tier => tier.resolution === 2160);
  const policy = request.is4k ? {...base,tiers:ultra.length ? ultra : base.tiers
    .filter((tier,index,tiers) => tiers.findIndex(t => t.source === tier.source) === index)
    .map(tier => ({...tier,resolution:2160 as const}))} : base;
  return {user,policy};
}
export function seerrInstance(url: string) {
  return createHash("sha256")
    .update(seerrBaseUrl(url).href)
    .digest("hex")
    .slice(0, 20);
}
