import path from "node:path";
import { z } from "zod";
import { videoFileIdentity } from "../media/download-members";

const relative = z.string().min(1).refine((value) => !path.isAbsolute(value) && !/[\\\x00-\x1f\x7f]/.test(value) &&
  value.split("/").every((part) => part && part !== "." && part !== ".."));
const count = z.number().int().nonnegative().safe();
export const tvSourceSchema = z.object({
  ref: z.object({ clientId: z.string().min(1), nativeId: z.string().regex(/^[a-f0-9]{40}$/) }),
  location: z.object({ rootId: z.literal("tv"), relativePath: relative }),
  offerKey: z.string().min(1), title: z.string(), provider: z.string(),
  manifest: z.object({ infoHash: z.string().regex(/^[a-f0-9]{40}$/), name: relative, size: count,
    files: z.array(z.object({ path: relative, size: count, identity: videoFileIdentity.optional() })).min(1).max(100_000) }),
}).refine((source) => source.ref.nativeId === source.manifest.infoHash &&
  source.manifest.files.reduce((sum, file) => sum + file.size, 0) === source.manifest.size &&
  new Set(source.manifest.files.map((file) => file.path.normalize("NFC").toLowerCase())).size === source.manifest.files.length);
export type TvSource = z.infer<typeof tvSourceSchema>;
