import type { Database } from "bun:sqlite";

/** An attempt can precede selection. Only add coverage once a batch has
 * been identified; a request for a season does not prove a pack's contents. */
export class AttemptStore {
  constructor(private readonly db: Database) {}

  start(input: { id: string; reason: string; createdAt: string; itemIds: readonly string[] }) {
    this.db.transaction(() => {
      this.db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES(?,?,'open',?)",
        [input.id,input.reason,input.createdAt]);
      this.cover(input.id,input.itemIds);
    }).immediate();
  }

  cover(id: string, itemIds: readonly string[]) {
    this.db.transaction(() => {
      for (const itemId of itemIds) {
        const added = this.db.run("INSERT INTO lifecycle_acquisition_items VALUES(?,?) ON CONFLICT DO NOTHING",[id,itemId]);
        if (added.changes) this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
          SELECT ?,reason,id,created_at FROM lifecycle_acquisitions WHERE id=?`,[itemId,id]);
      }
    }).immediate();
  }

  progress(id: string, state: { phase: string; error: string | null; updatedAt: string; finished: boolean }) {
    const result = this.db.run(`UPDATE lifecycle_acquisitions SET phase=?,error=?,updated_at=?,status=?,finished_at=?
      WHERE id=? AND status!='cancelled'`, [state.phase,state.error,state.updatedAt,
      state.finished ? "finished" : "open",state.finished ? state.updatedAt : null,id]);
    if (!result.changes) throw new Error("Missing or cancelled acquisition");
  }

  finish(id: string, at: string, status: "finished" | "cancelled" = "finished") {
    this.db.transaction(() => {
      const result = this.db.run("UPDATE lifecycle_acquisitions SET status=?,finished_at=? WHERE id=? AND status='open'",
        [status,at,id]);
      if (result.changes) this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT item_id,?,acquisition_id,? FROM lifecycle_acquisition_items WHERE acquisition_id=?`, [status,at,id]);
    }).immediate();
  }
}
