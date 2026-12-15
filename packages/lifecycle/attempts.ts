import type { Database } from "bun:sqlite";

// Unlike acquisition eligibility, withdrawal requires positive history for
// every owner. A suspended request is still a claim, and a missing reservation
// or request must produce a null row rather than disappear from the proof.
export const transferClaims = `
  SELECT x.transfer_id,x.acquisition_id,m.item_id,d.id AS request_id,d.withdrawn_at
  FROM lifecycle_acquisition_transfers x
  LEFT JOIN lifecycle_acquisition_items m ON m.acquisition_id=x.acquisition_id AND m.reserved=1
  LEFT JOIN lifecycle_demands d ON d.item_id=m.item_id`;

// Include unclaimed members: they still participate in transfer and file
// proofs even after the last person wanting that part of a pack withdraws.
export const attemptDemand = `
  SELECT m.acquisition_id,m.item_id,r.id AS request_id,a.required_request_id
  FROM lifecycle_acquisition_items m
  JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
  LEFT JOIN lifecycle_request_items d ON d.item_id=m.item_id
    AND (a.required_request_id IS NULL OR d.id=a.required_request_id)
    AND NOT EXISTS(SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=m.item_id)
  LEFT JOIN lifecycle_requests r ON r.id=d.id AND r.withdrawn_at IS NULL
  WHERE m.reserved=1`;

/** An attempt can precede selection. Only add coverage once a batch has
 * been identified; a request for a season does not prove a pack's contents. */
export class AttemptStore {
  constructor(private readonly db: Database) {}

  // A batch has one decision, visible in each participating item's history.
  // A job searching independently for several formats can narrow it to one.
  decision(id: string, choice: {
    releaseId: string; transferId?: string; cursor?: string; rankingId?: string; reason?: string;
    hash?: string; action?: "next" | "stop"; position?: number; baseline?: string;
  }, at: string, itemId: string | null = null) {
    if (!this.db.inTransaction) throw new Error("Expected acquisition decision transaction");
    const result = this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT m.item_id,?,?,? FROM lifecycle_acquisition_items m
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open'
      WHERE m.acquisition_id=? AND m.reserved=1 AND (? IS NULL OR m.item_id=?)`,
      [choice.reason ? "candidate-rejected" : "candidate-selected",JSON.stringify({ ...choice,acquisitionId:id }),at,id,itemId,itemId]);
    if (!result.changes) throw new Error("Decision requires a reserved item in an open acquisition");
  }

  decisions(id: string, itemId: string | null = null) {
    return this.db.query<{event:string;reference:string},[string,string|null]>(`
      SELECT e.event,e.reference FROM lifecycle_acquisition_items m
      JOIN lifecycle_events e ON e.item_id=m.item_id
      WHERE m.acquisition_id=?1 AND m.reserved=1 AND (?2 IS NULL OR m.item_id=?2)
        AND e.event IN ('candidate-rejected','candidate-selected') AND e.reference ->> '$.acquisitionId'=?1
      GROUP BY e.event,e.reference ORDER BY max(e.sequence)`).all(id,itemId);
  }

  /** Called in the withdrawal transaction. Unrelated suspended jobs must
   * not be cancelled just because they currently have no live claims. */
  abandonedBy(request: string) {
    if (!this.db.inTransaction) throw new Error("Expected withdrawal transaction");
    if (!this.db.query("SELECT 1 FROM lifecycle_requests WHERE id=? AND withdrawn_at IS NOT NULL").get(request))
      throw new Error("Expected a withdrawn request");
    // A directed action needs its original approval even if another user
    // wants the same items. A shared action needs any one live reservation.
    const rows = this.db.query<{id:string},[string]>(`
      SELECT id FROM lifecycle_acquisitions WHERE required_request_id=?1 AND status='open'
      UNION
      SELECT a.id FROM lifecycle_request_items r
      JOIN lifecycle_acquisition_items m ON m.item_id=r.item_id AND m.reserved=1
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open' AND a.required_request_id IS NULL
      WHERE r.id=?1 AND NOT EXISTS (
        SELECT 1 FROM (${attemptDemand}) live WHERE live.acquisition_id=a.id AND live.request_id IS NOT NULL
      )`).all(request);
    return new Set(rows.map(row => row.id));
  }

  wanted(id: string) {
    return this.db.query<{ item_id: string }, [string]>(`
      SELECT DISTINCT item_id FROM (${attemptDemand}) WHERE acquisition_id=? AND request_id IS NOT NULL`)
      .all(id).map(row => row.item_id);
  }

  start(input: { id: string; reason: string; createdAt: string; itemIds: readonly string[]; requiredRequest?: string }) {
    this.db.transaction(() => {
      if (input.requiredRequest !== undefined && !this.db.query(
        "SELECT 1 FROM lifecycle_requests WHERE id=? AND withdrawn_at IS NULL").get(input.requiredRequest))
        throw new Error("Missing active acquisition authorization");
      this.db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,required_request_id) VALUES(?,?,'open',?,?)",
        [input.id,input.reason,input.createdAt,input.requiredRequest ?? null]);
      this.cover(input.id,input.itemIds);
    }).immediate();
  }

  // Freeze executable scope before discovery. Keep omitted members as
  // history, but let another job reserve them if demand returns.
  reserve(id: string, itemIds: readonly string[], authorization: "keep" | "share" = "keep") {
    this.db.transaction(() => {
      if (authorization === "share") {
        if (!itemIds.length) throw new Error("Cannot share an empty reservation");
        this.db.run("UPDATE lifecycle_acquisitions SET required_request_id=NULL WHERE id=?",[id]);
      }
      this.db.run(`UPDATE lifecycle_acquisition_items SET reserved=0 WHERE acquisition_id=? AND reserved=1
        AND item_id NOT IN (SELECT value FROM json_each(?))`,[id,JSON.stringify(itemIds)]);
      this.cover(id,itemIds);
    }).immediate();
  }

  cover(id: string, itemIds: readonly string[], purpose: "reservation" | "evidence" = "reservation") {
    this.db.transaction(() => {
      for (const itemId of itemIds) {
        const added = this.db.run(`INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id,reserved)
          VALUES(?,?,?) ON CONFLICT DO NOTHING`,[id,itemId,Number(purpose === "reservation")]);
        if (!added.changes && purpose === "reservation")
          this.db.run("UPDATE lifecycle_acquisition_items SET reserved=1 WHERE acquisition_id=? AND item_id=? AND reserved=0",[id,itemId]);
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

  reopen(id: string, at: string) {
    this.db.transaction(() => {
      if (!this.db.run("UPDATE lifecycle_acquisitions SET status='open',finished_at=NULL WHERE id=? AND status!='open'",[id]).changes)
        throw new Error("Expected a closed acquisition");
      this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT item_id,'retried',acquisition_id,? FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1`, [at,id]);
    }).immediate();
  }
}
