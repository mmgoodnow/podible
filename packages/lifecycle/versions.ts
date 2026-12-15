import type { Database } from "bun:sqlite";
import { AttemptStore } from "./attempts";

type FileRef = { id: string; sequence: number; sourceId?: string | null };
type Coverage = { itemId: string; files: readonly FileRef[] };

// Called inside the same transaction as the catalog facts or workflow change.
export class VersionStore {
  constructor(private db: Database) {
    if (!db.inTransaction) throw new Error("Version writes require a transaction");
  }

  ensureScope(scope: string) {
    this.db.run("INSERT INTO lifecycle_publication_scopes(id) VALUES(?) ON CONFLICT DO NOTHING",[scope]);
  }

  // One fence per independently publishable group, not per file. A stale
  // worker must not promote even part of a group after eviction or repair.
  begin(scope: string, revision: number, at: string, version: string, items: readonly string[]) {
    if (!items.length) throw new Error("Missing publication coverage");
    if (!this.db.run(`INSERT INTO lifecycle_publication_intents
      SELECT id,revision,? FROM lifecycle_publication_scopes WHERE id=? AND revision=?`,
      [at,scope,revision]).changes) throw new Error("Stale publication revision");
    for (const item of items) this.stage(item,version);
  }

  advance(scope: string, revision: number) {
    return this.db.run("UPDATE lifecycle_publication_scopes SET revision=revision+1 WHERE id=? AND revision=?",
      [scope,revision]);
  }

  clear(scope: string, version: string, items: readonly string[]) {
    let removed = 0;
    for (const item of items)
      removed += this.db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND version_id=? AND status='staged'",
        [item,version]).changes;
    if (removed) this.db.run("DELETE FROM lifecycle_publication_intents WHERE scope=?",[scope]);
  }

  record(input: { id: string; acquisitionId: string | null; createdAt: string; items: readonly Coverage[] }) {
    if (!input.items.length) throw new Error("Version needs item coverage");
    // A verified pack can contain more than the original search batch.
    // Record what the attempt supplied without inventing new demand.
    if (input.acquisitionId !== null)
      new AttemptStore(this.db).cover(input.acquisitionId,input.items.map(item => item.itemId),"evidence");
    this.db.run("INSERT INTO lifecycle_versions VALUES(?,?,?)",[input.id,input.acquisitionId,input.createdAt]);
    for (const { itemId, files } of input.items) {
      this.db.run("INSERT INTO lifecycle_version_items VALUES(?,?)",[input.id,itemId]);
      this.link(input.id,itemId,files,input.acquisitionId);
    }
  }

  private link(version: string, item: string, files: readonly FileRef[], acquisition: string | null) {
    for (const file of files) {
      this.db.run("INSERT INTO lifecycle_version_files VALUES(?,?,?,?)",[version,item,file.id,file.sequence]);
      const source = file.sourceId === undefined ? acquisition : file.sourceId;
      if (source !== null)
        this.db.run("INSERT INTO lifecycle_file_sources VALUES(?,?,?,?)",[version,item,file.id,source]);
    }
  }

  // Only mutable, single-item editions may replace their file list.
  replaceFiles(version: string, item: string, files: readonly FileRef[], acquisition: string | null) {
    if (!this.db.run(`UPDATE lifecycle_versions SET acquisition_id=? WHERE id=? AND
      (SELECT count(*) FROM lifecycle_version_items WHERE version_id=?)=1 AND
      EXISTS(SELECT 1 FROM lifecycle_version_items WHERE version_id=? AND item_id=?)`,
      [acquisition,version,version,version,item]).changes) throw new Error("Unexpected version coverage");
    this.db.run("DELETE FROM lifecycle_version_files WHERE version_id=?",[version]);
    this.link(version,item,files,acquisition);
  }

  // A second policy on the same work can select an existing version.
  share(version: string, from: string, to: string) {
    this.requireFiles(from,version);
    if (!this.db.query(`SELECT 1 FROM lifecycle_items a JOIN lifecycle_items b USING(work_id,format)
      WHERE a.id=? AND b.id=?`).get(from,to)) throw new Error("Incompatible version items");
    if (!this.db.run("INSERT INTO lifecycle_version_items VALUES(?,?) ON CONFLICT DO NOTHING",[version,to]).changes) return;
    this.db.run(`INSERT INTO lifecycle_version_files SELECT version_id,?,file_id,sequence
      FROM lifecycle_version_files WHERE version_id=? AND item_id=?`,[to,version,from]);
    this.db.run(`INSERT INTO lifecycle_file_sources SELECT version_id,?,file_id,acquisition_id
      FROM lifecycle_file_sources WHERE version_id=? AND item_id=?`,[to,version,from]);
  }

  private requireFiles(item: string, version: string) {
    if (!this.db.query("SELECT 1 FROM lifecycle_version_files WHERE version_id=? AND item_id=?").get(version,item))
      throw new Error("Missing item files");
  }

  stage(item: string, version: string) {
    this.requireFiles(item,version);
    this.db.run("INSERT INTO lifecycle_publications VALUES(?,?,'staged')",[item,version]);
  }

  publish(item: string, version: string | null) {
    if (version === null) {
      this.db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND status='active'",[item]);
      return;
    }
    this.requireFiles(item,version);
    this.db.run(`INSERT INTO lifecycle_publications VALUES(?,?,'active')
      ON CONFLICT(item_id,status) DO UPDATE SET version_id=excluded.version_id`,[item,version]);
  }

  remove(version: string) {
    this.db.run("DELETE FROM lifecycle_versions WHERE id=?",[version]);
  }
}
