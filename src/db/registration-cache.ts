import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { sql } from "kysely";
import { z } from "zod";
import { inspectMetainfo } from "../media/metainfo";
import { dbSql, typedGet } from "./typed";

const digest = (key: string) => createHash("sha256").update(key).digest("hex");
export const registrationCacheRef = z.object({
  row: z.number().int().positive(), keyDigest: z.string().length(64), infoHash: z.string().regex(/^[a-f0-9]{40}$/),
}).strict();

// A cache key may contain tracker credentials. Only its fingerprint and an
// untrusted row locator belong in a job. Validate both on every recovery.
export class RegistrationCache {
  constructor(private db: Database) {}

  locate(key: string, provider: string, infoHash: string) {
    const row = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(sql<number>`rowid`.as("id"))
      .where("key", "=", key).where("provider", "=", provider).where("info_hash", "=", infoHash));
    return row ? registrationCacheRef.parse({ row: row.id, keyDigest: digest(key), infoHash }) : null;
  }

  resolve(ref: z.infer<typeof registrationCacheRef>, provider: string) {
    const row = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(["key","torrent_bytes"])
      .where(sql<number>`rowid`, "=", ref.row).where("provider", "=", provider).where("info_hash", "=", ref.infoHash));
    if (!row?.key || digest(row.key) !== ref.keyDigest || inspectMetainfo(row.torrent_bytes).infoHash !== ref.infoHash)
      throw new Error("Movie registration metadata changed");
    return row.torrent_bytes;
  }
}
