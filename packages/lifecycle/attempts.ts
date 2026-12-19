import type { Database } from "bun:sqlite";
import { decisionEvents, decisionOwner } from "./schema";

import type { Authority, Reservation } from "@podible/engine/demand";
export type { Authority };

// One-shot publications have a single writer, independent of persistent view IDs.
export const attemptScope = (id:string) => "attempt:" + id;

export function migrateDecisions(db: Database) {
  db.transaction(() => {
    const hasDecision = db.query("SELECT 1 FROM pragma_table_info(?) WHERE name='decision_json'");
    if (!hasDecision.get("lifecycle_acquisitions"))
      db.exec("ALTER TABLE lifecycle_acquisitions ADD COLUMN decision_json TEXT");
    for (const kind of ["movie", "tv"]) {
      const table = kind + "_attempt_keys";
      if (!hasDecision.get(table)) continue;
      // Preserve opaque receipts byte-for-byte, including unreadable legacy JSON.
      db.run(`UPDATE lifecycle_acquisitions AS a SET decision_json=k.decision_json
        FROM ${table} k WHERE a.id=? || k.id AND a.decision_json IS NULL AND k.decision_json IS NOT NULL`, [kind + ":"]);
      if (db.query(`SELECT 1 FROM ${table} k LEFT JOIN lifecycle_acquisitions a ON a.id=? || k.id
        WHERE k.decision_json IS NOT NULL AND a.decision_json IS NOT k.decision_json LIMIT 1`).get(kind + ":"))
        throw new Error("Unmatched acquisition decision in " + table);
      db.exec(`ALTER TABLE ${table} DROP COLUMN decision_json`);
    }
  }).immediate();
}

type Decision = {
  releaseId: string; transferId?: string; cursor?: string; rankingId?: string; reason?: string;
  hash?: string; action?: "next" | "stop"; position?: number; baseline?: string; jobId?: number;
};

// Evidence discovered after the handoff is not part of the reservation.
// Compare the exact identities, not just the number of surviving members.
export const reservationManifest = `(SELECT json_group_array(m.item_id ORDER BY m.item_id)
  FROM lifecycle_acquisition_items m WHERE m.acquisition_id=a.id AND m.reserved=1)`;

// A second viewer can still have other items in the same request after a
// damaged membership row disappears. Its surviving rows do not prove a
// withdrawal of this one. This is intentionally independent of suspension.
const missingClaim = `EXISTS (
  SELECT 1 FROM lifecycle_events e WHERE e.item_id=m.item_id
    AND e.event IN ('requested','extended','withdrawn','imported-request')
    AND NOT EXISTS (SELECT 1 FROM lifecycle_demands d WHERE d.id=e.reference AND d.item_id=e.item_id)
)`;

const uncertainClaim = `EXISTS (
  SELECT 1 FROM lifecycle_events e JOIN lifecycle_requests r ON r.id=e.reference
    WHERE e.item_id=m.item_id AND e.event='unconfirmed-scope' AND r.withdrawn_at IS NULL
)`;

export const incompleteClaims = `(${missingClaim} OR ${uncertainClaim})`;

// Unlike acquisition eligibility, withdrawal requires positive history for
// every owner. A suspended request is still a claim, and a missing reservation
// or request must produce a null row rather than disappear from the proof.
export const transferClaims = `
  SELECT x.transfer_id,x.acquisition_id,m.item_id,d.id AS request_id,d.withdrawn_at,
    a.authority='request' AND a.reservation_manifest=${reservationManifest}
      AND NOT ${incompleteClaims} AS proven
  FROM lifecycle_acquisition_transfers x
  LEFT JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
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

  saveDecision(id: string, json: string) {
    if (!this.db.inTransaction) throw new Error("Expected acquisition decision transaction");
    if (!this.db.run("UPDATE lifecycle_acquisitions SET decision_json=? WHERE id=?", [json,id]).changes)
      throw new Error("Missing acquisition for decision");
  }

  removeForWork(work: string, ids: readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Attempt removal requires a transaction");
    const selected = JSON.stringify(ids);
    if (this.db.query(`SELECT 1 FROM lifecycle_acquisition_items m JOIN lifecycle_items i ON i.id=m.item_id
      WHERE m.acquisition_id IN (SELECT value FROM json_each(?)) AND i.work_id<>? LIMIT 1`).get(selected,work))
      throw new Error("Cannot remove an acquisition shared with another work");
    this.db.run("DELETE FROM lifecycle_acquisition_items WHERE acquisition_id IN (SELECT value FROM json_each(?))",[selected]);
    this.db.run("DELETE FROM lifecycle_acquisitions WHERE id IN (SELECT value FROM json_each(?))",[selected]);
  }

  private sealReservation(id:string) {
    if (!this.db.inTransaction) throw new Error("Expected reservation transaction");
    this.db.run(`UPDATE lifecycle_acquisitions AS a SET reservation_manifest=${reservationManifest} WHERE id=?`,[id]);
  }

  authority(id:string) {
    const row = this.db.query<{authority:Authority; intact:number},[string]>(`
      SELECT a.authority, a.reservation_manifest IS ${reservationManifest}
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
          WHERE m.acquisition_id=a.id AND m.reserved=1 AND ${missingClaim}) AS intact
      FROM lifecycle_acquisitions a WHERE a.id=?`).get(id);
    if (!row || !row.intact) throw new Error("Incomplete acquisition authorization");
    return row.authority;
  }

  authorize(id:string, authority:"request"|"independent") {
    if (!this.db.inTransaction) throw new Error("Expected authorization transaction");
    // Joining an existing manual choice cannot revoke its independent grant.
    const prior = this.authority(id);
    if (prior !== authority && prior !== "both")
      this.db.run("UPDATE lifecycle_acquisitions SET authority=? WHERE id=?", [prior === "unknown" ? authority : "both",id]);
  }

  joinTransfer(owner:string, source:string, item:string, reference:string, at:string) {
    if (!this.db.inTransaction) throw new Error("Expected transfer authorization transaction");
    const result = this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT i.item_id,'manual-join',?,? FROM lifecycle_acquisition_items i
      JOIN lifecycle_acquisition_items s ON s.item_id=i.item_id AND s.acquisition_id=?
      WHERE i.acquisition_id=? AND i.reserved=1 AND i.item_id=?`,[reference,at,source,owner,item]);
    if (result.changes !== 1) throw new Error("Invalid download authorization");
    this.authorize(source,"independent");
  }

  // A batch has one decision, visible in each participating item's history.
  // A job searching independently for several formats can narrow it to one.
  decision(id: string, choice: Decision, at: string, itemId: string | null = null) {
    this.appendDecision(id,choice,at,itemId,false);
  }

  // A verified import can later be reported as the wrong file. Record
  // rejection of that exact source without reopening selection on it.
  rejectAttached(id: string, choice: Required<Pick<Decision,"releaseId"|"jobId"|"reason"|"action">>, at: string, itemId: string) {
    if (!this.db.query(`SELECT 1 FROM lifecycle_acquisition_releases
      WHERE acquisition_id=? AND release_id=?`).get(id,choice.releaseId))
      throw new Error("Rejected release is not part of this acquisition");
    this.appendDecision(id,choice,at,itemId,choice.reason === "wrong-file");
  }

  private appendDecision(id: string, choice: Decision, at: string, itemId: string | null, allowFinished: boolean) {
    if (!this.db.inTransaction) throw new Error("Expected acquisition decision transaction");
    const result = this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT m.item_id,?,?,? FROM lifecycle_acquisition_items m
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND (a.status='open' OR (? AND a.status='finished'))
      WHERE m.acquisition_id=? AND m.reserved=1 AND (? IS NULL OR m.item_id=?)`,
      [choice.reason ? "candidate-rejected" : "candidate-selected",
        JSON.stringify({ ...choice,acquisitionId:id,decisionId:crypto.randomUUID() }),at,Number(allowFinished),id,itemId,itemId]);
    if (!result.changes) throw new Error("Decision requires a reserved item in an open acquisition");
  }

  decisions(id: string, itemId: string | null = null) {
    // A batch choice must be identical for every reserved item. When a
    // caller supplies an item, it has an independent ranking and budget.
    const rows = this.db.query<{event:string;reference:string;members:number;expected:number},[string,string|null]>(`
      WITH members AS (
        SELECT item_id FROM lifecycle_acquisition_items
        WHERE acquisition_id=?1 AND reserved=1 AND (?2 IS NULL OR item_id=?2)
      )
      SELECT e.event,e.reference,count(DISTINCT m.item_id) AS members,(SELECT count(*) FROM members) AS expected
      FROM members m
      JOIN lifecycle_events e ON e.item_id=m.item_id
      WHERE ${decisionEvents} AND (${decisionOwner})=?1
      GROUP BY e.event,e.reference ORDER BY max(e.sequence)`).all(id,itemId);
    if (rows.some(row => row.members !== row.expected)) throw new Error("Mismatched selection checkpoint");
    return rows.map(({event,reference}) => ({event,reference}));
  }

  // Claims belong to the reserved items, not to every item in the same
  // work. Directed approvals are filtered in attemptDemand. A staged
  // external write must stay with its writer until it has been retracted.
  reservation(id: string): Reservation {
    const authority = this.authority(id);
    const uncertain = !!this.db.query(`SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=? AND m.reserved=1 AND ${uncertainClaim} LIMIT 1`).get(id);
    const stagedWrites = !!this.db.query(`SELECT 1 FROM lifecycle_publication_intents
      WHERE scope=?`).get(attemptScope(id));
    return { id, authority, wanted:this.wanted(id).length > 0, uncertain, stagedWrites };
  }

  affectedBy(request: string) {
    if (!this.db.inTransaction) throw new Error("Expected withdrawal transaction");
    // A contribution is a source, not a second writer. Only its coordinator
    // can settle the whole group. Do not revoke a sibling on the same transfer.
    return this.db.query<{id:string},[string]>(`
      SELECT id FROM lifecycle_acquisitions WHERE required_request_id=?1 AND status='open'
      UNION
      SELECT a.id FROM lifecycle_request_items r
      JOIN lifecycle_acquisition_items m ON m.item_id=r.item_id AND m.reserved=1
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open' AND a.required_request_id IS NULL
      WHERE r.id=?1
        AND NOT EXISTS (
          SELECT 1 FROM lifecycle_contributions c JOIN jobs writer ON writer.id=c.job_id
          WHERE c.acquisition_id=a.id AND c.purpose<>'history' AND writer.acquisition_id<>a.id
        )`).all(request).map(row => this.reservation(row.id));
  }

  wanted(id: string) {
    return this.db.query<{ item_id: string }, [string]>(`
      SELECT DISTINCT item_id FROM (${attemptDemand}) WHERE acquisition_id=? AND request_id IS NOT NULL`)
      .all(id).map(row => row.item_id);
  }

  start(input: { id: string; reason: string; createdAt: string; itemIds: readonly string[]; requiredRequest?: string; authority?:Authority }) {
    this.db.transaction(() => {
      if (input.requiredRequest !== undefined && !this.db.query(
        "SELECT 1 FROM lifecycle_requests WHERE id=? AND withdrawn_at IS NULL").get(input.requiredRequest))
        throw new Error("Missing active acquisition authorization");
      this.db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,required_request_id,authority) VALUES(?,?,'open',?,?,?)",
        [input.id,input.reason,input.createdAt,input.requiredRequest ?? null,input.authority ?? "request"]);
      this.addItems(input.id,input.itemIds,"reservation");
    }).immediate();
  }

  // Freeze executable scope before discovery. Keep omitted members as
  // history, but let another job reserve them if demand returns.
  reserve(id: string, itemIds: readonly string[], authorization: "keep" | "share" = "keep") {
    this.db.transaction(() => {
      this.authority(id);
      if (authorization === "share") {
        if (!itemIds.length) throw new Error("Cannot share an empty reservation");
        this.db.run("UPDATE lifecycle_acquisitions SET required_request_id=NULL WHERE id=?",[id]);
      }
      this.db.run(`UPDATE lifecycle_acquisition_items SET reserved=0 WHERE acquisition_id=? AND reserved=1
        AND item_id NOT IN (SELECT value FROM json_each(?))`,[id,JSON.stringify(itemIds)]);
      this.addItems(id,itemIds,"reservation");
    }).immediate();
  }

  handoff(id:string, items:readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Expected handoff transaction");
    if (!items.length) return;
    this.authority(id);
    const result = this.db.run(`UPDATE lifecycle_acquisition_items SET reserved=0
      WHERE acquisition_id=? AND reserved=1 AND item_id IN (SELECT value FROM json_each(?))`,[id,JSON.stringify(items)]);
    if (result.changes) this.sealReservation(id);
  }

  cover(id:string, itemIds:readonly string[], purpose:"evidence") {
    this.addItems(id,itemIds,purpose);
  }

  private addItems(id: string, itemIds: readonly string[], purpose: "reservation" | "evidence") {
    this.db.transaction(() => {
      for (const itemId of itemIds) {
        const added = this.db.run(`INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id,reserved)
          VALUES(?,?,?) ON CONFLICT DO NOTHING`,[id,itemId,Number(purpose === "reservation")]);
        if (!added.changes && purpose === "reservation")
          this.db.run("UPDATE lifecycle_acquisition_items SET reserved=1 WHERE acquisition_id=? AND item_id=? AND reserved=0",[id,itemId]);
        if (added.changes) this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
          SELECT ?,reason,id,created_at FROM lifecycle_acquisitions WHERE id=?`,[itemId,id]);
      }
      if (purpose === "reservation") this.sealReservation(id);
    }).immediate();
  }

  static migrateRetainedRegistrations(db: Database) {
    if (!db.inTransaction) throw new Error("Retained registration migration requires a transaction");
    db.exec(`UPDATE lifecycle_acquisitions SET status='cancelled',phase='snatched',error=NULL
      WHERE status='finished' AND phase='failed' AND error='Registration retained without a download'
        AND id GLOB 'book:*'`);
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
