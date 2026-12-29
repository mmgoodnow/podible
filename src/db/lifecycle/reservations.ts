import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { ownsReservation, type Writer } from "@podible/engine/demand";
import { exclusiveTransfer } from "./transfer-access";
import { observedTransfer } from "./playback-record";
import { attemptDemand, reservationManifest } from "@podible/lifecycle/store";

// A continuation is not a new grant of demand or file ownership. Snapshot
// the exact item overlap and the last event the new job could have seen.
export function installHandoffs(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_job_handoffs(
    job_id INTEGER NOT NULL REFERENCES operations(receipt) ON DELETE CASCADE,
    previous_job_id INTEGER NOT NULL REFERENCES operations(receipt) ON DELETE CASCADE,
    item_id TEXT NOT NULL REFERENCES lifecycle_items(id) ON DELETE CASCADE,
    through_sequence INTEGER NOT NULL CHECK(through_sequence>=0),
    PRIMARY KEY(job_id,item_id), CHECK(previous_job_id<job_id)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_job_successors ON lifecycle_job_handoffs(previous_job_id);`);
}

// The outer query names the acquisition "a". An undecided receipt must
// not hide a grant that may have changed the client or library. A matching,
// verified publication is already acknowledged. A withdrawal may discard it
// before activation if the separate staged-write check also clears.
export const pendingWrite = sql`EXISTS(
  SELECT 1 FROM lifecycle_engine_events e WHERE e.acquisition_id=a.id
    AND e.turn=(SELECT max(turn) FROM lifecycle_engine_events WHERE acquisition_id=a.id AND decision IS NOT NULL)
    AND e.decision->>'$.effects[0].action.kind' IN ('add','reconcile','publish','check-publication')
    AND NOT EXISTS(
      SELECT 1 FROM lifecycle_engine_events r WHERE r.acquisition_id=e.acquisition_id AND r.turn=e.turn+1
        AND e.decision->>'$.effects[0].action.kind' IN ('publish','check-publication')
        AND r.event->>'$.kind'='receipt' AND r.event->>'$.receipt.intent'=e.decision->>'$.effects[0].id'
        AND r.event->>'$.receipt.result.kind'='publication' AND r.event->>'$.receipt.result.value.result.kind'='ready'
        AND r.event->>'$.receipt.result.value.version'=e.decision->>'$.effects[0].action.version'
        AND r.event->>'$.receipt.result.value.destination'=e.decision->>'$.effects[0].action.destination'
    ))`;

export type Lookup = {
  aliases?:ReadonlyMap<string,number>;
  retainedKey?(id:string):number|undefined;
  request?:string; unscoped?:boolean; exclude?:number;
  reason?:string; pinned?:number; directed?:boolean;
};
// Ownership is read from acquisitions. A timer only establishes liveness.
// When the committing worker disappears, a pending add still fences a retry.
type OwnerRow = {
  id:string; reason:string; authority:string; required_request_id:string|null;
  status:string|null; footprint:string|null; publisher:number; effect:number;
  claims:string; specific:number; retained:number; polls:string|null;
};
// A cancelled timer never proves custody. Match its last committed poll to
// the original registration and all consumers before offering it for restart.
function retainedPolls(db:Database, id:string, polls:string|null) {
  const expected:string[]=JSON.parse(polls ?? "[]");
  if (!expected.length) return false;
  const rows=typedAll(db,sql<{transfer:string;root:string}>`
    SELECT t.id transfer,t.location_json->>'$.rootId' root
    FROM lifecycle_acquisition_transfers x JOIN lifecycle_transfers t ON t.id=x.transfer_id
    WHERE x.acquisition_id=${id}`);
  return rows.length===expected.length && rows.every(({transfer,root})=>{
    const observed=observedTransfer(db,id,transfer);
    return !!root && expected.includes(transfer) && observed?.id===transfer && !!observed.registration &&
      observed.protection==="isolated-writes" && exclusiveTransfer(db,id,{...observed,returning:true},root);
  });
}

export function reservedAcquisitions(db:Database, ids:readonly string[], lookup:Lookup = {}, returning=false) {
  const {aliases,request,unscoped,exclude,pinned,directed,reason} = lookup;
  if (directed) return [];
  const rows = typedAll(db, sql<OwnerRow>`
    SELECT a.id,a.reason,a.authority,a.required_request_id,o.status,
      a.status='cancelled' AS retained,o.state_json->'$.polls' AS polls,
      CASE WHEN a.reservation_manifest IS ${sql.raw(reservationManifest)} THEN a.reservation_manifest END AS footprint,
      EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE publisher_id=a.id) AS publisher,
      (EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
       OR EXISTS(SELECT 1 FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
          WHERE v.acquisition_id=a.id AND p.status='staged')
       OR ${pendingWrite}) AS effect,
      a.decision_json->>'$.specific'=1 AS specific,
      (SELECT json_group_array(item_id) FROM (${sql.raw(attemptDemand)}) d
        WHERE d.acquisition_id=a.id AND d.request_id=${request ?? null}) AS claims
    FROM lifecycle_acquisitions a LEFT JOIN operations o ON o.id='acquisition:'||a.id
      AND o.kind='acquisition' AND o.input_json->>'$.acquisitionId'=a.id
    WHERE (${returning ? sql`a.status='cancelled' AND a.reason='initial' AND a.authority='request'
        AND a.required_request_id IS NULL AND o.status='cancelled' AND o.stage='run'
        AND o.state_json->>'$.wake'='transfer-poll'
        AND o.state_json->>'$.turn'=(SELECT max(e.turn) FROM lifecycle_engine_events e WHERE e.acquisition_id=a.id)
        AND a.id IN (SELECT acquisition_id FROM lifecycle_acquisition_items
          WHERE reserved=1 AND item_id IN (SELECT value FROM json_each(${JSON.stringify(ids)})))` : sql`0`})
      OR (a.status='open' AND a.id IN (
      SELECT m.acquisition_id FROM lifecycle_acquisition_items m WHERE m.reserved=1 AND m.item_id IN (
        SELECT sibling.item_id FROM lifecycle_acquisition_items wanted
        JOIN lifecycle_acquisitions batch ON batch.id=wanted.acquisition_id AND batch.status='open'
        JOIN lifecycle_acquisition_items sibling ON sibling.acquisition_id=batch.id AND sibling.reserved=1
        WHERE wanted.reserved=1 AND wanted.item_id IN (SELECT value FROM json_each(${JSON.stringify(ids)}))
      )
      UNION SELECT value FROM json_each(${aliases ? JSON.stringify([...aliases.keys()]) : null})
      UNION SELECT id FROM lifecycle_acquisitions WHERE required_request_id=${request ?? null} AND reservation_manifest='[]'
    )) ORDER BY a.created_at,a.rowid`);
  const requested = new Set(ids);
  return rows.flatMap(row => {
    const {id, status} = row;
    if (row.retained && (!row.footprint || row.specific || row.publisher || !retainedPolls(db,id,row.polls))) return [];
    const key = row.retained ? lookup.retainedKey?.(id) : aliases?.get(id);
    if (aliases && key===undefined) throw Error("Invalid acquisition target");
    if (!status && !aliases && !id.startsWith("discovery:")) return [];
    if (!status || !row.footprint || row.authority==="unknown")
      throw Error("Incomplete acquisition authorization");
    const writer:Writer<string> = { id, ...(row.retained && {retained:true}), outstanding:!!row.publisher || !!row.effect,
      state:status==="failed" ? "failed" : status==="cancelled" ? "cancelled" :
        status==="done" ? "complete" : "live" };
    const limited = !!row.specific;
    if ((exclude !== undefined && key===exclude) || (reason && reason!==row.reason) ||
        (pinned!==undefined && (pinned ? !limited || String(pinned)!==id : limited))) return [];
    const footprint:string[] = JSON.parse(row.footprint);
    const covered:string[] = request ? JSON.parse(row.claims) : footprint;
    const bound = request && !footprint.length && row.required_request_id===request;
    const items = bound || (unscoped && covered.length) ? [...ids] : covered.filter(item=>requested.has(item));
    return [{owner:key===undefined ? {id} : {id,key},footprint,items,writer,
      occupied:ownsReservation(writer),specific:limited,publishing:!!row.publisher}];
  });
}
