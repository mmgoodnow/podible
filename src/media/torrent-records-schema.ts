import { z } from "zod";
import type { DownloadLocation } from "./torrent-client";

export type TorrentOwnership = { backend: string | null; root_path: string | null; root_token: string | null; ownership_tag: string | null };
export type TorrentRecord = TorrentOwnership & {
  id: number; transfer_id: string; client_id: string; native_id: string; location_json: string; offer_key: string; observation_json: string | null;
};
const locationSchema = z.object({ rootId: z.string().min(1), relativePath: z.string().min(1) }).strict();
export function torrentLocation(value: unknown): DownloadLocation { return locationSchema.parse(value); }
export function assertTorrentRecordAgreement(existing: TorrentRecord, location: DownloadLocation, ownership: TorrentOwnership) {
  const old = torrentLocation(JSON.parse(existing.location_json));
  if (old.rootId !== location.rootId || old.relativePath !== location.relativePath)
    throw new Error("Torrent binding uses another layout");
  for (const field of ["backend", "root_path", "root_token", "ownership_tag"] as const)
    if (ownership[field] !== null && existing[field] !== null && ownership[field] !== existing[field])
      throw new Error(`Torrent ownership conflicts at ${field}`);
}
