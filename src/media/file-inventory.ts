import { videoMembers } from "../db/lifecycle/video-members";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { libraryFormats } from "./formats";
import { InventoryStore } from "@podible/lifecycle/store";
import { refreshProofs } from "../db/lifecycle/file-proofs";
import { usesLifecycle } from "../db/lifecycle/installation";
import { editionKeys } from "../db/lifecycle/book-editions";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import type { Database } from "bun:sqlite";
import { z } from "zod";

// Existing database scopes group versions; they are not individual episodes.
export const inventoryScopeSchema = z.object({
  media: z.enum(libraryFormats), targetId: z.number().int().positive().safe(),
}).strict();
type InventoryScope = z.infer<typeof inventoryScopeSchema>;
export const isBookFormat = (media: InventoryScope["media"]) => media === "audio" || media === "ebook";

export type AssetFileClaim = {
  path: string;
  sourcePath?: string | null;
  identityPath?: string | null;
  size: number;
  start: number;
  end: number;
  durationMs: number;
  title?: string | null;
};

// The enclosing asset/version transaction owns both claims and their mappings.
export function claimAssetFiles(db: Database, assetId: number, files: AssetFileClaim[], now: string) {
  if (!db.inTransaction) throw new Error("File claims require a transaction");
  if (usesLifecycle(db)) {
    const inventory = new InventoryStore(db);
    const insert = db.query(`INSERT INTO asset_file_keys
      (asset_id,source_path,identity_path,start,end,duration_ms,title,updated_at) VALUES(?,?,?,?,?,?,?,?)`);
    for (const file of files) {
      const { lastInsertRowid } = insert.run(assetId, file.sourcePath ?? null, file.identityPath ?? null,
        file.start, file.end, file.durationMs, file.title ?? null, now);
      inventory.claim({ id: "asset:" + lastInsertRowid, path: file.path, sizeBytes: file.size });
    }
    return;
  }
  const insertFile = db.query(
    `INSERT INTO asset_files (asset_id, path, source_path, identity_path, size, start, end, duration_ms, title, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
  );
  for (const file of files) {
    insertFile.run(
      assetId,
      file.path,
      file.sourcePath ?? null,
      file.identityPath ?? null,
      file.size,
      file.start,
      file.end,
      file.durationMs,
      file.title ?? null,
      now
    );
  }
}

export function claimManagedFile(db: Database, file: { id: string; relativePath: string; sizeBytes: number; probe: unknown },
  now: string, allowIdentical?: (value: unknown) => string) {
  if (!db.inTransaction) throw new Error("File claims require a transaction");
  const converted = usesLifecycle(db);
  const encode = allowIdentical ?? JSON.stringify;
  if (allowIdentical) {
    const stored = managedFile(db, file.id);
    if (stored) {
      if (stored.relative_path !== file.relativePath || stored.size_bytes !== file.sizeBytes ||
          encode(JSON.parse(stored.probe_json)) !== encode(file.probe))
        throw new Error("Managed content identity is already occupied by different content");
      return;
    }
  }
  if (converted) {
    db.query("INSERT INTO managed_content_file_keys(id,probe_json,created_at) VALUES(?,?,?)")
      .run(file.id, encode(file.probe), now);
    new InventoryStore(db).claim({ id: "managed:" + file.id, path: file.relativePath, sizeBytes: file.sizeBytes });
    refreshProofs(db, { managedFileId: file.id });
    return;
  }
  db.query("INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES(?,?,?,?,?)")
    .run(file.id, file.relativePath, file.sizeBytes, encode(file.probe), now);
}

export function managedFile(db: Database, id: string) {
  return db.query("SELECT relative_path,size_bytes,probe_json FROM managed_content_files WHERE id=?").get(id) as
    { relative_path: string; size_bytes: number; probe_json: string } | null;
}

export function bookUsesPath(db: Database, path: string) {
  return !!db.query("SELECT 1 FROM asset_files WHERE path=? OR identity_path=? OR source_path=? LIMIT 1").get(path, path, path);
}

export function bookFilesUnder(db: Database, directory: string) {
  const prefix = directory + "/", upper = directory + "0";
  return db.query<{ n: number }, string[]>(`SELECT COUNT(*) AS n FROM asset_files WHERE
    path=? OR (path>=? AND path<?) OR source_path=? OR (source_path>=? AND source_path<?)
    OR identity_path=? OR (identity_path>=? AND identity_path<?)`)
    .get(directory, prefix, upper, directory, prefix, upper, directory, prefix, upper)!.n;
}

/** Detect a changed file across async checks without reading the media payload. */
export async function physicalFileProof(files: readonly { path: string; size: number }[]) {
  if (!files.length) return null;
  const proof = [];
  try {
    for (const file of files) {
      const stat = await fs.lstat(file.path);
      if (!stat.isFile() || stat.size <= 0 || stat.size !== file.size || await fs.realpath(file.path) !== file.path)
        return null;
      await fs.access(file.path, fs.constants.R_OK);
      proof.push([stat.dev, stat.ino, stat.size, stat.mtimeMs, stat.ctimeMs]);
    }
  } catch (error) {
    if (["ENOENT", "ENOTDIR", "EACCES", "ELOOP"].includes((error as NodeJS.ErrnoException).code ?? "")) return null;
    throw error;
  }
  return JSON.stringify(proof);
}

export class FileInventory {
  constructor(private readonly db: Database) {}
  hasFiles(scope: InventoryScope): boolean {
    inventoryScopeSchema.parse(scope);
    if (isBookFormat(scope.media)) return !!this.db.query(`SELECT 1 FROM asset_files f
      JOIN assets a ON a.id=f.asset_id JOIN ${editionKeys(this.db)} m ON m.id=a.manifestation_id AND m.book_id=a.book_id
      WHERE a.book_id=? AND m.kind=? LIMIT 1`).get(scope.targetId, scope.media);
    return !!this.db.query(`SELECT 1 FROM ${scope.media}_versions v JOIN ${videoMembers(this.db,scope.media)} f ON f.version_id=v.id
      JOIN ${videoHistory(this.db,scope.media).keys} a ON a.id=v.acquisition_id
      WHERE a.target_id=? AND NOT EXISTS(SELECT 1 FROM media_content_losses l WHERE l.file_id=f.file_id) LIMIT 1`).get(scope.targetId);
  }
  contentRevision(scope: InventoryScope): string {
    inventoryScopeSchema.parse(scope);
    if (isBookFormat(scope.media)) {
      const rows = this.db.query(`SELECT f.id,f.path,f.size,f.updated_at FROM asset_files f
        JOIN assets a ON a.id=f.asset_id JOIN ${editionKeys(this.db)} m ON m.id=a.manifestation_id AND m.book_id=a.book_id
        WHERE a.book_id=? AND m.kind=? ORDER BY f.id`).all(scope.targetId, scope.media);
      return createHash("sha256").update(JSON.stringify(rows)).digest("hex");
    }
    const row = this.db.query(`SELECT COALESCE(MAX(v.id),0) AS newest, COUNT(DISTINCT f.file_id) AS files
      FROM ${scope.media}_versions v JOIN ${videoMembers(this.db,scope.media)} f ON f.version_id=v.id
      JOIN ${videoHistory(this.db,scope.media).keys} a ON a.id=v.acquisition_id
      WHERE a.target_id=? AND NOT EXISTS(SELECT 1 FROM media_content_losses l WHERE l.file_id=f.file_id)`)
      .get(scope.targetId) as { newest: number; files: number };
    return `${row.newest}:${row.files}`;
  }
  files(scope: InventoryScope, sizes: number[]) {
    return [...this.filePages(scope, sizes)].flat();
  }
  *filePages(scope: InventoryScope, sizes: number[]) {
    inventoryScopeSchema.parse(scope);
    const unique = [...new Set(z.array(z.number().int().nonnegative().safe()).parse(sizes))];
    for (let start = 0; start < unique.length; start += 250) {
      const batch = unique.slice(start, start + 250), params = batch.map(() => "?").join(",");
      type File = { id: string; relative_path: string; size_bytes: number };
      const media = scope.media;
      const book = isBookFormat(media);
      const query = this.db.query<File, (number | string)[]>(book ? `SELECT 'book-file:' || f.id AS id,
      f.path AS relative_path,f.size AS size_bytes FROM asset_files f
      JOIN assets a ON a.id=f.asset_id JOIN ${editionKeys(this.db)} m ON m.id=a.manifestation_id AND m.book_id=a.book_id
      WHERE a.book_id=? AND m.kind=? AND f.size IN (${params}) AND f.id>?
      ORDER BY f.id LIMIT 250` : `SELECT DISTINCT f.id,f.relative_path,f.size_bytes FROM managed_content_files f
      JOIN ${videoMembers(this.db,media)} vf ON vf.file_id=f.id
      JOIN ${scope.media}_versions v ON v.id=vf.version_id
      JOIN ${videoHistory(this.db,media).keys} a ON a.id=v.acquisition_id
      WHERE a.target_id=? AND f.size_bytes IN (${params}) AND f.id>?
      AND NOT EXISTS(SELECT 1 FROM media_content_losses l WHERE l.file_id=f.id)
      ORDER BY f.id LIMIT 250`);
      let cursor: string | number = book ? 0 : "";
      for (;;) {
        const rows = book ? query.all(scope.targetId, scope.media, ...batch, cursor) : query.all(scope.targetId, ...batch, cursor);
        if (!rows.length) break;
        yield rows;
        if (rows.length < 250) break;
        cursor = book ? Number(rows.at(-1)!.id.slice("book-file:".length)) : rows.at(-1)!.id;
      }
    }
  }
}
