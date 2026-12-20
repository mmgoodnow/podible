import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { link, unlink } from "node:fs/promises";
import path from "node:path";

// Also embedded in the standalone Bun program sent by export-prod-corpus-case.
export const sharedAssetFiles = `(
  SELECT k.id, k.asset_id, f.path, k.source_path, f.size_bytes AS size,
         k.start, k.end, k.duration_ms, k.title, k.updated_at, k.identity_path
  FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id
)`;

export const missingInventory = `SELECT 1 FROM asset_file_keys k
  LEFT JOIN lifecycle_files f ON f.id=k.inventory_id WHERE f.id IS NULL LIMIT 1`;

export function assetFileSource(db: Database) {
  if (!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='asset_file_keys'`))
    return "asset_files";
  // An inner join must not silently shorten a recording on an incomplete backup.
  if (typedGet(db, dbSql.selectFrom("asset_file_keys as k")
    .leftJoin("lifecycle_files as f", "f.id", "k.inventory_id")
    .select("k.id").where("f.id", "is", null).limit(1)))
    throw new Error("Missing lifecycle inventory for asset files");
  return sharedAssetFiles;
}

export async function runRepair(repair: (db: Database, transcriptsDir: string) => Promise<void>) {
  using db = new Database("/config/podible.sqlite", { readwrite: true, create: false });
  db.exec("PRAGMA foreign_keys = ON");
  await repair(db, "/config/transcripts");
}

export function orderedAssets(db: Database, manifestationId: number) {
  return typedAll(db, dbSql.selectFrom("assets").select(["id", "duration_ms"])
    .where("manifestation_id", "=", manifestationId).orderBy("sequence_in_manifestation").orderBy("id"));
}

const CHAPTER_ANALYSIS_ALGORITHM_VERSION = "2026-04-22-atempo-2x-v1";
type FileRow = { path: string; identity_path?: string | null; size: number };

// Mirror chapter-analysis.ts: stat the physical path but hash the original identity.
export function fingerprintReader(db: Database) {
  const source = sql.raw(assetFileSource(db));
  const files = (id: number) => typedAll(db, sql<FileRow>`SELECT * FROM ${source}
    WHERE asset_id = ${id} ORDER BY start, id`);
  return async (manifestationId: number) => {
    const containers = orderedAssets(db, manifestationId).map(asset => ({ asset, rows: files(asset.id) }));
    if (!containers.length || containers.some(c => !c.rows.length)) return null;
    const parts = await Promise.all(containers.map(async ({ asset, rows }) => {
      const fingerprint = createHash("sha256").update(JSON.stringify({
        version: CHAPTER_ANALYSIS_ALGORITHM_VERSION,
        kind: "transcript",
        model: "whisper-1",
        assetId: asset.id,
        durationMs: asset.duration_ms,
        files: await Promise.all(rows.map(async file => ({
          path: file.identity_path ?? file.path,
          size: file.size,
          mtimeMs: (await Bun.file(file.path).stat()).mtimeMs,
        }))),
      })).digest("hex");
      return `${asset.id}:${fingerprint}`;
    }));
    return createHash("sha1").update(parts.join("|")).digest("hex");
  };
}

// Live artifacts include a content hash after the manifestation fingerprint.
// Never relabel these immutable files as transcripts of different audio.
export function isRecoveryFile(name: string, id: number) {
  return name.startsWith(`m${id}-`) && name.endsWith(".json") && !/-[a-f0-9]{40}-[a-f0-9]{64}\.json$/.test(name);
}

// Offline repairs must not overwrite another artifact or move the only copy
// before both database updates commit.
export async function installTranscript(db: Database, oldPath: string, newPath: string, update: () => void) {
  const move = path.resolve(oldPath) !== path.resolve(newPath);
  if (move) await link(oldPath, newPath);
  try {
    db.transaction(update)();
  } catch (error) {
    if (move) await unlink(newPath);
    throw error;
  }
  if (move) await unlink(oldPath);
}
