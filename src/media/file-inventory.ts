import { libraryFormats } from "./formats";
import { InventoryStore, retainedVersionFiles } from "@podible/lifecycle/store";
import { usesLifecycle } from "../db/lifecycle/installation";
import { bookPathClaims } from "../db/lifecycle/files";
import { attributedVideoVersions } from "../db/lifecycle/video-versions";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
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
    return;
  }
  db.query("INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES(?,?,?,?,?)")
    .run(file.id, file.relativePath, file.sizeBytes, encode(file.probe), now);
}

export function managedFile(db: Database, id: string) {
  const sql = usesLifecycle(db)
    ? `SELECT f.path AS relative_path,f.size_bytes,k.probe_json FROM managed_content_file_keys k
        JOIN lifecycle_files f ON f.id=k.inventory_id WHERE k.id=?`
    : "SELECT relative_path,size_bytes,probe_json FROM managed_content_files WHERE id=?";
  return db.query<{relative_path:string;size_bytes:number;probe_json:string},[string]>(sql).get(id);
}

export function bookReferences(db: Database, paths: string[]) {
  const wanted = new Set(paths);
  const found = new Set<string>();
  if (!wanted.size) return found;
  const rows = db.query<{path:string;identity_path:string|null;source_path:string|null},[string]>(`
    WITH wanted AS MATERIALIZED (SELECT value FROM json_each(?))
    SELECT path,identity_path,source_path FROM ${bookPathClaims(db)}
    WHERE path IN wanted OR identity_path IN wanted OR source_path IN wanted`);
  for (const row of rows.iterate(JSON.stringify(paths))) {
    for (const path of [row.path,row.identity_path,row.source_path])
      if (path !== null && wanted.has(path)) found.add(path);
  }
  return found;
}

export function bookFilesUnder(db: Database, directory: string) {
  const prefix = directory + "/", upper = directory + "0";
  return db.query<{ n: number }, string[]>(`SELECT COUNT(*) AS n FROM ${bookPathClaims(db)} WHERE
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
      // As in book adoption, macOS can resolve a hardlinked leaf to its
      // peer. Verify the directory chain and inspect the leaf without following it.
      const parent = path.dirname(file.path);
      if (path.resolve(file.path) !== file.path || await fs.realpath(parent) !== parent) return null;
      const stat = await fs.lstat(file.path);
      if (!stat.isFile() || stat.size <= 0 || stat.size !== file.size)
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

type Entry = { id:string; relative_path:string; size_bytes:number };

// The catalog translates public IDs and registered storage names. It cannot
// grant file membership by association with an acquisition or a book.
function retainedFiles(db:Database, scope:InventoryScope) {
  const {media,targetId} = inventoryScopeSchema.parse(scope);
  if (!usesLifecycle(db)) {
    // Pre-cutover databases have no shared version membership yet.
    return isBookFormat(media) ? {
      sql:`SELECT 'book-file:' || f.id AS id,f.path AS relative_path,f.size AS size_bytes
        FROM asset_files f JOIN assets a ON a.id=f.asset_id
        JOIN manifestations m ON m.id=a.manifestation_id AND m.book_id=a.book_id
        WHERE a.book_id=?1 AND m.kind=?2`,
      args:[targetId,media],
    } : {
      sql:`SELECT DISTINCT f.id,f.relative_path,f.size_bytes FROM managed_content_files f
        JOIN ${media}_version_files vf ON vf.file_id=f.id JOIN ${media}_versions v ON v.id=vf.version_id
        JOIN ${media}_acquisitions a ON a.id=v.acquisition_id
        WHERE a.target_id=?1 AND NOT EXISTS(SELECT 1 FROM media_content_losses l WHERE l.file_id=f.id)`,
      args:[targetId],
    };
  }
  const items = media === "tv"
    ? db.query<{item_id:string},[number]>("SELECT item_id FROM lifecycle_tv_items WHERE target_id=?").all(targetId).map(row => row.item_id)
    : [media+":"+targetId];
  const storage = isBookFormat(media)
    ? "SELECT inventory_id,'book-file:' || id AS id FROM asset_file_keys"
    : `SELECT inventory_id,id FROM managed_content_file_keys k
      WHERE NOT EXISTS(SELECT 1 FROM media_content_losses l WHERE l.file_id=k.id)`;
  const origin = media === "movie" || media === "tv"
    ? `JOIN ${attributedVideoVersions(db,media)} h ON h.storage_id=f.version_id` : "";
  return {
    sql:`SELECT DISTINCT s.id,f.path AS relative_path,f.size_bytes FROM (${retainedVersionFiles}) f
      ${origin}
      JOIN (${storage}) s ON s.inventory_id=f.id`,
    args:[JSON.stringify(items)],
  };
}

export class FileInventory {
  constructor(private readonly db: Database) {}

  hasFiles(scope: InventoryScope): boolean {
    const {sql,args} = retainedFiles(this.db,scope);
    return !!this.db.query(`SELECT 1 FROM (${sql}) LIMIT 1`).get(...args);
  }

  contentRevision(scope: InventoryScope): string {
    const {sql,args} = retainedFiles(this.db,scope);
    const hash = createHash("sha256");
    const files = this.db.query<Entry,(string|number)[]>(`SELECT * FROM (${sql}) ORDER BY id`);
    for (const file of files.iterate(...args)) hash.update(JSON.stringify([file.id,file.relative_path,file.size_bytes]));
    return hash.digest("hex");
  }

  files(scope: InventoryScope, sizes: number[]) {
    return [...this.filePages(scope, sizes)].flat();
  }

  *filePages(scope: InventoryScope, sizes: number[]) {
    const {sql,args} = retainedFiles(this.db,scope);
    const unique = [...new Set(z.array(z.number().int().nonnegative().safe()).parse(sizes))];
    if (!unique.length) return;
    // Prove each pack once. Page the matching metadata, not a live SQLite
    // cursor: the caller awaits filesystem work between pages.
    const rows = this.db.query<Entry,(string|number)[]>(`SELECT * FROM (${sql})
      WHERE size_bytes IN (SELECT value FROM json_each(?)) ORDER BY id`).all(...args, JSON.stringify(unique));
    for (let i = 0; i < rows.length; i += 250) yield rows.slice(i, i + 250);
  }
}
