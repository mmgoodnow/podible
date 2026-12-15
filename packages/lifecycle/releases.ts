import type { Database } from "bun:sqlite";

/** A release may exist before an acquisition selects it. */
export class ReleaseStore {
  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Release writes require a transaction");
  }

  register({ id, provider, externalId }: { id: string; provider: string; externalId: string | null }) {
    this.db.run("INSERT INTO lifecycle_releases(id,provider,external_id) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING",
      [id,provider,externalId]);
    if (!this.db.query("SELECT 1 FROM lifecycle_releases WHERE id=? AND provider=? AND external_id IS ?")
      .get(id,provider,externalId)) throw new Error("Release identity conflict");
  }

  // A reservation alone says nothing about an existing release's provider.
  reserve(id: string) {
    this.db.run("INSERT INTO lifecycle_releases(id,provider) VALUES(?,'unknown') ON CONFLICT(id) DO NOTHING", [id]);
  }

  attach(acquisitionId: string, releaseId: string) {
    this.db.run(`INSERT INTO lifecycle_acquisition_releases(acquisition_id,release_id)
      VALUES(?,?) ON CONFLICT(acquisition_id,release_id) DO NOTHING`, [acquisitionId,releaseId]);
  }
}
