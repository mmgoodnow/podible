import type { Database } from "bun:sqlite";
import { dbSql, typedGet, typedRun, sql } from "@podible/database";

/** A release may exist before an acquisition selects it. */
export class ReleaseStore {
  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Release writes require a transaction");
  }

  register({ id, provider, externalId }: { id: string; provider: string; externalId: string | null }) {
    typedRun(this.db, dbSql.insertInto("lifecycle_releases").values({ id, provider, external_id: externalId })
      .onConflict(oc => oc.column("id").doNothing()));
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_releases").select("id")
      .where("id", "=", id).where("provider", "=", provider).where("external_id", "is", externalId)))
      throw new Error("Release identity conflict");
  }

  // A reservation alone says nothing about an existing release's provider.
  reserve(id: string) {
    typedRun(this.db, dbSql.insertInto("lifecycle_releases").values({ id, provider: "unknown" })
      .onConflict(oc => oc.column("id").doNothing()));
  }

  removePrivate(ids: readonly string[]) {
    // Remaining users block removal via the release foreign key.
    typedRun(this.db, dbSql.deleteFrom("lifecycle_releases")
      .where("id", "in", sql<string>`(SELECT value FROM json_each(${JSON.stringify(ids)}))`));
  }

  updateProvider(id: string, provider: string) {
    typedRun(this.db, dbSql.updateTable("lifecycle_releases").set({ provider }).where("id", "=", id));
  }

  retractSelection(acquisition: string, release: string, reserved: boolean) {
    typedRun(this.db, dbSql.deleteFrom("lifecycle_acquisition_releases")
      .where("acquisition_id", "=", acquisition).where("release_id", "=", release)
      .where(eb => eb.not(eb.exists(eb.selectFrom("lifecycle_version_origins").select("release_id")
        .where("acquisition_id", "=", acquisition).where("release_id", "=", release))))
      .where(eb => eb.not(eb.exists(eb.selectFrom("lifecycle_source_pairs").select("release_id")
        .where("acquisition_id", "=", acquisition).where("release_id", "=", release)))));
    if (!reserved) typedRun(this.db, dbSql.deleteFrom("lifecycle_releases").where("id", "=", release)
      .where(eb => eb.not(eb.exists(eb.selectFrom("lifecycle_acquisition_releases").select("release_id")
        .where("release_id", "=", release)))));
  }

  attach(acquisitionId: string, releaseId: string) {
    typedRun(this.db, dbSql.insertInto("lifecycle_acquisition_releases")
      .values({ acquisition_id: acquisitionId, release_id: releaseId })
      .onConflict(oc => oc.columns(["acquisition_id", "release_id"]).doNothing()));
  }
}
