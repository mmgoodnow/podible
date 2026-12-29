import { operationReceipts } from "@podible/database";
import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { sourceOrigin, SourceStore } from "./contributions";
import { ReleaseStore } from "./releases";
import type { Database } from "bun:sqlite";
import { decisionEvents, decisionOwner } from "./schema";

import type { Authority, Reservation } from "@podible/engine/demand";
export type { Authority };

// One-shot publications have a single writer, independent of persistent view IDs.
export const attemptScope = (id:string) => "attempt:" + id;

type Decision = {
  feed?: {entries:number[];kind:string;target:number};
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

  saveDecision(id: string, json: string, batch?: readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Expected acquisition decision transaction");
    // Freeze coverage before writing the receipt. A rejected batch must
    // not leave a decision behind even if the enclosing command catches it.
    if (batch?.length) this.reserve(id,batch,"share");
    if (!typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions").set({ decision_json: json })
      .where("id", "=", id)).changes)
      throw new Error("Missing acquisition for decision");
  }

  removeForWork(work: string, ids: readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Attempt removal requires a transaction");
    const selected = JSON.stringify(ids);
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_acquisition_items as m")
      .innerJoin("lifecycle_items as i", "i.id", "m.item_id")
      .select("m.item_id")
      .where("m.acquisition_id", "in", sql<string>`(select value from json_each(${selected}))`)
      .where("i.work_id", "<>", work).limit(1)))
      throw new Error("Cannot remove an acquisition shared with another work");
    typedRun(this.db, dbSql.deleteFrom("lifecycle_acquisition_items")
      .where("acquisition_id", "in", sql<string>`(select value from json_each(${selected}))`));
    typedRun(this.db, dbSql.deleteFrom("lifecycle_acquisitions")
      .where("id", "in", sql<string>`(select value from json_each(${selected}))`));
  }

  private sealReservation(id:string) {
    if (!this.db.inTransaction) throw new Error("Expected reservation transaction");
    typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions as a")
      .set({ reservation_manifest: sql.raw<string>(reservationManifest) }).where("id", "=", id));
  }

  authority(id:string) {
    const row = typedGet(this.db, sql<{authority:Authority; intact:number}>`
      SELECT a.authority, a.reservation_manifest IS ${sql.raw(reservationManifest)}
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
          WHERE m.acquisition_id=a.id AND m.reserved=1 AND ${sql.raw(missingClaim)}) AS intact
      FROM lifecycle_acquisitions a WHERE a.id=${id}`);
    if (!row || !row.intact) throw new Error("Incomplete acquisition authorization");
    return row.authority;
  }

  joinTransfer(owner:string, source:string, item:string, reference:string, at:string) {
    if (!this.db.inTransaction) throw new Error("Expected transfer authorization transaction");
    const result = typedRun(this.db, dbSql.insertInto("lifecycle_events")
      .columns(["item_id", "event", "reference", "occurred_at"])
      .expression(dbSql.selectFrom("lifecycle_acquisition_items as i")
        .innerJoin("lifecycle_acquisition_items as s", "s.item_id", "i.item_id")
        .select(eb => ["i.item_id", eb.val("manual-join").as("event"), eb.val(reference).as("reference"), eb.val(at).as("occurred_at")])
        .where("s.acquisition_id", "=", sourceOrigin(this.db,source).acquisition_id)
        .where("i.acquisition_id", "=", owner).where("i.reserved", "=", 1).where("i.item_id", "=", item)));
    if (result.changes !== 1) throw new Error("Invalid download authorization");
    new SourceStore(this.db).authorize(source,"independent");
  }

  // A batch has one decision, visible in each participating item's history.
  // A job searching independently for several formats can narrow it to one.
  decision(id: string, choice: Decision, at: string, itemId: string | readonly string[] | null = null) {
    this.appendDecision(id,choice,at,itemId,false);
  }

  // A verified import can later be reported as the wrong file. Record
  // rejection of that exact source without reopening selection on it.
  rejectAttached(id: string, choice: Required<Pick<Decision,"releaseId"|"jobId"|"reason"|"action">>, at: string, itemId: string) {
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_acquisition_releases").select("acquisition_id")
      .where("acquisition_id", "=", id).where("release_id", "=", choice.releaseId)))
      throw new Error("Rejected release is not part of this acquisition");
    this.appendDecision(id,choice,at,itemId,choice.reason === "wrong-file");
  }

  private appendDecision(id: string, choice: Decision, at: string, itemId: string | readonly string[] | null, allowFinished: boolean) {
    if (!this.db.inTransaction) throw new Error("Expected acquisition decision transaction");
    const event = choice.reason ? "candidate-rejected" : "candidate-selected";
    const reference = JSON.stringify({ ...choice, acquisitionId:id, decisionId:crypto.randomUUID() });
    const members = dbSql.selectFrom("lifecycle_acquisition_items as m")
      .innerJoin("lifecycle_acquisitions as a", "a.id", "m.acquisition_id")
      .select(eb => ["m.item_id", eb.val(event).as("event"), eb.val(reference).as("reference"), eb.val(at).as("occurred_at")])
      .where("a.status", "in", allowFinished ? ["open", "finished"] : ["open"])
      .where("m.acquisition_id", "=", id).where("m.reserved", "=", 1);
    const items = typeof itemId === "string" ? [itemId] : itemId;
    const result = typedRun(this.db, dbSql.insertInto("lifecycle_events")
      .columns(["item_id", "event", "reference", "occurred_at"])
      .expression(items === null ? members : members.where(sql<boolean>`m.item_id IN (SELECT value FROM json_each(${JSON.stringify(items)}))`)));
    if (!result.changes || (items && result.changes!==items.length)) throw new Error("Decision requires a reserved item in an open acquisition");
  }

  decisions(id: string, itemId: string | null = null) {
    // A batch choice must be identical for every reserved item. When a
    // caller supplies an item, it has an independent ranking and budget.
    const rows = typedAll(this.db, sql<{event:string;reference:string;members:number;expected:number}>`
      WITH members AS (
        SELECT item_id FROM lifecycle_acquisition_items
        WHERE acquisition_id=${id} AND reserved=1 AND (${itemId} IS NULL OR item_id=${itemId})
      )
      SELECT e.event,e.reference,count(DISTINCT m.item_id) AS members,(SELECT count(*) FROM members) AS expected
      FROM members m
      JOIN lifecycle_events e ON e.item_id=m.item_id
      WHERE ${sql.raw(decisionEvents)} AND (${sql.raw(decisionOwner)})=${id}
      GROUP BY e.event,e.reference ORDER BY max(e.sequence)`);
    if (rows.some(row => row.members !== row.expected)) throw new Error("Mismatched selection checkpoint");
    return rows.map(({event,reference}) => ({event,reference}));
  }

  // Claims belong to the reserved items, not to every item in the same
  // work. Directed approvals are filtered in attemptDemand. A staged
  // external write must stay with its writer until it has been retracted.
  reservation(id: string): Reservation {
    const authority = this.authority(id);
    const uncertain = !!typedGet(this.db, dbSql.selectFrom("lifecycle_acquisition_items as m").select("m.item_id")
      .where("m.acquisition_id", "=", id).where("m.reserved", "=", 1)
      .where(sql.raw<boolean>(uncertainClaim)).limit(1));
    const stagedWrites = !!typedGet(this.db, dbSql.selectFrom("lifecycle_publication_intents").select("scope")
      .where("scope", "=", attemptScope(id)));
    return { id, authority, wanted:this.wanted(id).length > 0, uncertain, stagedWrites };
  }

  affectedBy(request: string) {
    if (!this.db.inTransaction) throw new Error("Expected withdrawal transaction");
    // A contribution is a source, not a second writer. Only its coordinator
    // can settle the whole group. Do not revoke a sibling on the same transfer.
    return typedAll(this.db, sql<{id:string}>`
      SELECT id FROM lifecycle_acquisitions WHERE required_request_id=${request} AND status='open'
      UNION
      SELECT a.id FROM lifecycle_acquisitions a
      WHERE a.status='open' AND a.required_request_id IS NULL
        -- Check both sides of the seal. A lost or substituted member must
        -- still reach reservation() so the withdrawal rolls back.
        AND EXISTS (
          SELECT 1 FROM lifecycle_request_items r WHERE r.id=${request}
            AND (r.item_id IN (SELECT value FROM json_each(a.reservation_manifest))
              OR EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
                WHERE m.acquisition_id=a.id AND m.reserved=1 AND m.item_id=r.item_id))
        )
        AND NOT EXISTS (
          SELECT 1 FROM lifecycle_contributions c JOIN operation_receipts writer ON writer.id=c.job_id
          WHERE c.acquisition_id=a.id AND c.release_id=a.id AND c.purpose<>'history' AND writer.acquisition_id<>a.id
        )`).map(row => this.reservation(row.id));
  }

  // Read every reserved member, including withdrawn parts. Claim counts on
  // the item alone cannot establish permission for a directed acquisition.
  scope(id:string, expected?:{workId?:string;reason?:string;settling?:boolean;authority?:Authority;importing?:boolean}) {
    const authority = this.authority(id);
    if (!expected?.importing && authority !== (expected?.authority ?? "request"))
      throw Error("Incomplete acquisition authorization");
    if (expected?.settling && typedGet(this.db, dbSql.selectFrom("lifecycle_versions").select("acquisition_id")
      .where("acquisition_id", "=", id)))
      throw Error("Cannot settle registration after staging");
    const members = typedAll(this.db, sql<{
      id:string;workId:string;reason:string;format:string;policyKey:string;active:string|null;wanted:number;uncertain:number;
    }>`
      SELECT i.id,i.work_id AS workId,a.reason,i.format,i.policy_key AS policyKey,
        p.version_id AS active,max(m.request_id IS NOT NULL) AS wanted,${sql.raw(uncertainClaim)} AS uncertain
      FROM (${sql.raw(attemptDemand)}) m LEFT JOIN lifecycle_items i ON i.id=m.item_id
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      WHERE a.id=${id} AND (a.status=${expected?.settling ? "cancelled" : "open"}
        OR (${Number(!!expected?.importing)} AND a.status='finished')) GROUP BY m.item_id ORDER BY i.id`);
    if (members.some(m => !m.id || m.uncertain)) throw Error("Incomplete acquisition authorization");
    if (expected && (!members.length || members.some(m => m.workId !== (expected.workId ?? members[0]!.workId) ||
        (expected.reason !== undefined && m.reason !== expected.reason))))
      throw Error("Missing or mismatched acquisition coverage");
    return members;
  }

  wanted(id: string) {
    return typedAll(this.db, sql<{ item_id: string }>`
      SELECT DISTINCT item_id FROM (${sql.raw(attemptDemand)}) WHERE acquisition_id=${id} AND request_id IS NOT NULL`).map(row => row.item_id);
  }

  start(input: { id: string; reason: string; createdAt: string; itemIds: readonly string[]; requiredRequest?: string; authority?:Authority }) {
    this.db.transaction(() => {
      if (input.requiredRequest !== undefined && !typedGet(this.db, dbSql.selectFrom("lifecycle_requests").select("id")
        .where("id", "=", input.requiredRequest).where("withdrawn_at", "is", null)))
        throw new Error("Missing active acquisition authorization");
      typedRun(this.db, dbSql.insertInto("lifecycle_acquisitions").values({
          id: input.id, reason: input.reason, status: "open", created_at: input.createdAt,
          required_request_id: input.requiredRequest ?? null,
          authority: input.authority ?? "request",
        }));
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
        // An upgrade is never transferable to another viewer.
        typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions").set({ required_request_id: null })
          .where("id", "=", id).where("reason", "<>", "upgrade"));
      }
      typedRun(this.db, dbSql.updateTable("lifecycle_acquisition_items").set({ reserved: 0 })
        .where("acquisition_id", "=", id).where("reserved", "=", 1)
        .where("item_id", "not in", sql<string>`(select value from json_each(${JSON.stringify(itemIds)}))`));
      this.addItems(id,itemIds,"reservation");
    }).immediate();
  }

  handoff(id:string, items:readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Expected handoff transaction");
    if (!items.length) return;
    this.authority(id);
    const result = typedRun(this.db, dbSql.updateTable("lifecycle_acquisition_items").set({ reserved: 0 })
      .where("acquisition_id", "=", id).where("reserved", "=", 1)
      .where("item_id", "in", sql<string>`(select value from json_each(${JSON.stringify(items)}))`));
    if (result.changes) this.sealReservation(id);
  }

  cover(id:string, itemIds:readonly string[], purpose:"evidence") {
    this.addItems(id,itemIds,purpose);
  }

  private addItems(id: string, itemIds: readonly string[], purpose: "reservation" | "evidence") {
    this.db.transaction(() => {
      for (const itemId of itemIds) {
        const added = typedRun(this.db, dbSql.insertInto("lifecycle_acquisition_items").values({
            acquisition_id: id, item_id: itemId, reserved: Number(purpose === "reservation"),
          })
          .onConflict(oc => oc.doNothing()));
        if (!added.changes && purpose === "reservation")
          typedRun(this.db, dbSql.updateTable("lifecycle_acquisition_items").set({ reserved: 1 })
            .where("acquisition_id", "=", id).where("item_id", "=", itemId).where("reserved", "=", 0));
        if (added.changes) typedRun(this.db, dbSql.insertInto("lifecycle_events")
          .columns(["item_id", "event", "reference", "occurred_at"])
          .expression(dbSql.selectFrom("lifecycle_acquisitions")
            .select(eb => [eb.val(itemId).as("item_id"), "reason", "id", "created_at"]).where("id", "=", id)));
      }
      if (purpose === "reservation") this.sealReservation(id);
    }).immediate();
  }

  recordSource(release:Parameters<ReleaseStore["register"]>[0], item:string,
    sourceReason:"initial"|"upgrade"|"recovery"|"manual", phase:string, at:string, writer?:number|string) {
    const releases = new ReleaseStore(this.db);
    let owner = release.id;
    if (writer === undefined) {
      const reason = sourceReason === "manual" ? "initial" : sourceReason;
      this.start({id:owner,reason,createdAt:at,authority:"unknown",itemIds:[item]});
    } else if (typeof writer === "string") {
      const row = typedGet(this.db, dbSql.selectFrom("lifecycle_acquisitions as a")
        .innerJoin("lifecycle_acquisition_items as m", "m.acquisition_id", "a.id")
        .select("a.id").where("a.id", "=", writer).where("a.status", "=", "open")
        .where("m.reserved", "=", 1).where("m.item_id", "=", item)
        .where(sql<boolean>`a.reservation_manifest=${sql.raw(reservationManifest)}`));
      if (!row || this.authority(row.id)==="unknown") throw Error("Missing release writer");
      owner = row.id;
    } else {
      const row = typedGet(this.db, dbSql.selectFrom(operationReceipts.as("j"))
        .innerJoin("lifecycle_acquisitions as a", "a.id", "j.acquisition_id")
        .innerJoin("lifecycle_acquisition_items as m", "m.acquisition_id", "a.id")
        .select("a.id").where("m.reserved", "=", 1)
        .where("j.id", "=", writer).where("m.item_id", "=", item)
        .where(eb => eb.or([eb("a.status", "=", "open"), sql<boolean>`${phase} = 'cancelled'`])));
      if (!row || this.authority(row.id)==="unknown") throw Error("Missing release writer");
      owner = row.id;
    }
    releases.register(release);
    releases.attach(owner,release.id);
    new SourceStore(this.db).add(owner,release.id,sourceReason,phase,at);
    if (writer === undefined) this.settleSource(owner,phase,null,at);
  }

  // An independently imported source has no coordinator to close its grant.
  // Never let an individual part close or reopen a shared acquisition.
  sourceProgress(release:string, phase:string, error:string|null, at:string) {
    if (new SourceStore(this.db).progress(release,phase,error,at) === release)
      this.settleSource(release,phase,error,at);
  }

  private settleSource(id:string, phase:string, error:string|null, at:string) {
    if (phase !== "snatched" && phase !== "cancelled" &&
        typedGet(this.db, dbSql.selectFrom("lifecycle_acquisitions").select("id").where("id", "=", id)
          .where("status", "=", "cancelled")))
      throw Error("Missing or cancelled acquisition");
    // Standalone imports retain their original receipt for inventory conversion.
    typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions").set({ phase, error, updated_at: at })
      .where("id", "=", id));
    if (phase === "cancelled") this.finish(id,at,"cancelled");
    else if (phase === "imported" || phase === "failed") this.finish(id,at);
    else if (typedGet(this.db, dbSql.selectFrom("lifecycle_acquisitions").select("id").where("id", "=", id)
      .where("status", "<>", "open")))
      this.reopen(id,at);
  }

  retrySource(release:string, at:string) {
    const source = typedGet(this.db, dbSql.selectFrom("lifecycle_release_sources as s")
      .innerJoin("lifecycle_acquisitions as a", "a.id", "s.acquisition_id")
      .select(["s.phase", "a.status", "a.id"]).where("s.release_id", "=", release));
    if (!source) throw Error("Missing release origin");
    if (source.phase === "cancelled") this.sourceProgress(release,"snatched",null,at);
    else if (source.id === release && source.phase === "failed" && source.status === "finished") this.reopen(release,at);
  }

  finish(id: string, at: string, status: "finished" | "cancelled" = "finished") {
    this.db.transaction(() => {
      const result = typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions").set({ status, finished_at: at })
        .where("id", "=", id).where("status", "=", "open"));
      if (result.changes) typedRun(this.db, dbSql.insertInto("lifecycle_events")
        .columns(["item_id", "event", "reference", "occurred_at"])
        .expression(dbSql.selectFrom("lifecycle_acquisition_items")
          .select(eb => ["item_id", eb.val(status).as("event"), "acquisition_id", eb.val(at).as("occurred_at")])
          .where("acquisition_id", "=", id)));
    }).immediate();
  }

  reopen(id: string, at: string) {
    this.db.transaction(() => {
      if (!typedRun(this.db, dbSql.updateTable("lifecycle_acquisitions").set({ status: "open", finished_at: null })
        .where("id", "=", id).where("status", "!=", "open")).changes)
        throw new Error("Expected a closed acquisition");
      typedRun(this.db, dbSql.insertInto("lifecycle_events")
        .columns(["item_id", "event", "reference", "occurred_at"])
        .expression(dbSql.selectFrom("lifecycle_acquisition_items")
          .select(eb => ["item_id", eb.val("retried").as("event"), "acquisition_id", eb.val(at).as("occurred_at")])
          .where("acquisition_id", "=", id).where("reserved", "=", 1)));
    }).immediate();
  }
}
