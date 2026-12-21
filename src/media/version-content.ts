import { sql, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { videoMembers } from "../db/lifecycle/video-members";

export function assertVersionContentAvailable(db: Database, kind: "movie" | "tv", versionId: number) {
  if (typedGet(db, sql`SELECT 1 FROM ${sql.raw(videoMembers(db,kind))} f JOIN media_content_losses l ON l.file_id=f.file_id WHERE f.version_id=${versionId} LIMIT 1`))
    throw new Error("Version contains confirmed missing content; reacquire into new canonical identities");
}
