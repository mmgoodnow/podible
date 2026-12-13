import { z } from "zod";
import { createHash } from "node:crypto";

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
export function seerrInstance(url: string) {
  return createHash("sha256")
    .update(seerrBaseUrl(url).href)
    .digest("hex")
    .slice(0, 20);
}
