import type { Database } from "bun:sqlite";
import { sharedVideoHistory, videoHistory } from "../src/db/lifecycle/video-attempts";
import { sharedVideoTransfers, videoTransfers } from "../src/db/lifecycle/transfer-links";

// Reports must not run startup migrations on immutable backups.
export function snapshotVideo(db: Database, media: "movie" | "tv") {
  if (db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get()) {
    const rows = db.query<{revision:number},[]>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
    if (rows.length === 1 && [5,6,7,8].includes(rows[0]!.revision))
      return { attempts: media + "_acquisitions", transfers: media + "_acquisition_downloads" };
    if (rows.length === 1 && [9,10,11].includes(rows[0]!.revision))
      return { attempts: sharedVideoHistory(media), transfers: sharedVideoTransfers(media) };
  }
  return { attempts: videoHistory(db,media).attempts, transfers: videoTransfers(db,media) };
}
