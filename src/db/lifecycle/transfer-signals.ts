import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import type { Claim } from "@podible/operations/store";

// A retry deadline only describes an empty search while it still names
// the current decision. Provider holds keep their original deadline.
export function waitingForRelease(table: "o" | "operations") {
  const state = sql.ref(table+".state_json");
  return sql<number>`${sql.ref(table+".status")}='waiting' AND ${state}->>'$.wake'='retry'
    AND ${state}->>'$.searchHold' IS NULL
    AND ${state}->>'$.turn'=(SELECT max(turn) FROM lifecycle_engine_events e
      WHERE e.acquisition_id=${sql.ref(table+".input_json")}->>'$.acquisitionId')`;
}

// A completion can only ask the owner to check the same registration again.
export function transferSignals(raw: string | null): string[] {
  return JSON.parse(raw ?? "{}")?.transferSignals ?? [];
}

// Only a new completion may change this part of a lease between claim and start.
export function changedSignals(claim: Claim, current: Pick<Claim,"wake_seq"|"state_json">) {
  if (claim.kind!=="acquisition" || claim.wake_seq>=current.wake_seq) return false;
  const cursor = (raw:string|null) => {
    const {transferSignals:_, publicationSignal:_publication, ...state} = JSON.parse(raw ?? "{}");
    return JSON.stringify(state);
  };
  return cursor(claim.state_json)===cursor(current.state_json);
}

const live = sql`
  FROM operations o
  JOIN lifecycle_acquisitions a ON a.id=o.input_json->>'$.acquisitionId'
    AND o.id='acquisition:'||a.id AND a.status='open'`;
const registered = sql`
  JOIN lifecycle_source_pairs m ON m.acquisition_id=a.id
  JOIN lifecycle_transfers t ON t.id=m.transfer_id AND t.registration_id IS NOT NULL
    AND t.id='torrent:'||t.client_id||':'||t.native_id`;

// The first read races the daemon before the add receipt establishes a
// registration. Only the last durable intent can name that pending add.
export function transferSubscribers(db: Database, source?: string) {
  const action = sql`e.decision->'$.effects[0].action'`;
  const rows = typedAll(db, sql<{id:string; state_json:string|null; transfer:string}>`
    SELECT o.id,o.state_json,t.id AS transfer ${live} ${registered}
    WHERE o.kind='acquisition' AND o.stage='run' AND o.status IN ('waiting','running')
      AND (${source ?? null} IS NULL OR 'torrent:'||t.native_id=${source ?? null})
      AND (o.status='running' OR t.id IN (SELECT value FROM json_each(o.state_json,'$.polls'))
        OR (o.state_json->>'$.wake'='transfer-poll' AND json_type(o.state_json,'$.polls') IS NULL))
    UNION ALL
    SELECT o.id,o.state_json,'torrent:'||(${action}->>'$.placement.client')||':'||(${action}->>'$.expected.revision')
    ${live}
    JOIN lifecycle_engine_events e ON e.acquisition_id=a.id
      AND e.turn=(SELECT max(turn) FROM lifecycle_engine_events WHERE acquisition_id=a.id)
    WHERE o.kind='acquisition' AND o.stage='run' AND o.status='running'
      AND ${action}->>'$.kind'='add'
      AND (${source ?? null} IS NULL OR 'torrent:'||(${action}->>'$.expected.revision')=${source ?? null})`);
  const updates = new Map<string,{transferSignals:string[]}>();
  for (const row of rows) {
    const state = updates.get(row.id) ?? JSON.parse(row.state_json ?? "{}");
    state.transferSignals ??= [];
    if (state.transferSignals.includes(row.transfer)) continue;
    state.transferSignals.push(row.transfer);
    updates.set(row.id,state);
  }
  return updates;
}

export function ownsTransfer(db:Database, claim:Claim, transfer:string) {
  return !!typedGet(db, sql`SELECT 1 ${live} ${registered}
    WHERE o.id=${claim.id} AND o.lease=${claim.lease} AND t.id=${transfer}`);
}
