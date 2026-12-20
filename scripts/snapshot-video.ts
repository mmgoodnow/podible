import { dbSql, sql, typedGet, typedAll } from "@podible/database";
import type { Database } from "bun:sqlite";
import { revision } from "../src/db/lifecycle/installation";
import { sharedVideoHistory } from "../src/db/lifecycle/video-attempts";
import { sharedVideoTransfers } from "../src/db/lifecycle/transfer-links";

// Reports must not run startup migrations on immutable backups.
export function snapshotVideo(db: Database, media: "movie" | "tv") {
  if (typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'`)) {
    const rows = typedAll(db, dbSql.selectFrom("lifecycle_installation").select("revision").limit(2));
    if (rows.length === 1 && [5,6,7,8].includes(rows[0]!.revision))
      return { attempts: media + "_acquisitions", transfers: media + "_acquisition_downloads", shared: true };
    if (rows.length === 1 && rows[0]!.revision >= 9 && rows[0]!.revision <= revision)
      return { attempts: sharedVideoHistory(media), transfers: sharedVideoTransfers(media), shared: true };
    throw new Error("Unsupported lifecycle snapshot");
  }
  if (typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE name GLOB 'lifecycle_*' LIMIT 1`))
    throw new Error("Unsupported lifecycle snapshot");
  return { attempts: media + "_acquisitions", transfers: media + "_acquisition_downloads", shared: false };
}
