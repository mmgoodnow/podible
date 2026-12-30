import type { Claim, Transition } from "@podible/operations/store";
import type { Wake } from "@podible/engine/values/engine";
import { ownsTransfer, transferPolls, transferSignals } from "../../db/lifecycle/transfer-signals";
import { operations } from "./operations";
import { immediateTransaction } from "../../db-transaction";
import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import type { IndependentWork } from "../../db/operations";
import { sql, typedAll, typedGet } from "@podible/database";
import { AttemptStore } from "@podible/lifecycle/store";
import { acquisitionFamily } from "../../db/lifecycle/admission-scope";
import { acquisitionWork, reuseWork } from "../../db/lifecycle/acquisition-schedule";
import { targetLock } from "../../media/reuse-policy";
import { crossSeed } from "./transfers";
import { pendingFeedOwners, projectContinuation } from "./engine-feed-storage";

type Operation = Parameters<IndependentWork["accepts"]>[0];
export type Work = { kind: "acquisition", id: string, family: FamilyIdentity } | { kind: "reuse", id: string };

export const lifecycleKinds = [acquisitionWork.kind, reuseWork.kind];

export function foregroundOwners(db: Database, rows: readonly (Operation & { due_ms: number })[], now: number) {
  return pendingFeedOwners(db, rows.flatMap(row => row.kind === acquisitionWork.kind && row.due_ms <= now
    ? [row.id.slice(row.kind.length + 1)] : []));
}

// Registrations project durable identity, capacity and resources. This
// adapter does not inspect competitors or acquire a lease.
export function lifecycleRegistration(db: Database, families: readonly FamilyIdentity[], row: Operation, foreground: ReadonlySet<string>) {
  const policy = row.kind === acquisitionWork.kind ? acquisitionWork :
    row.kind === reuseWork.kind ? reuseWork : undefined;
  if (!policy) return;
  if (!policy.accepts(row)) throw Error("Invalid independent operation");
  const id = row.id.slice(row.kind.length + 1);
  const reuse = policy === reuseWork;
  return {
    policy, reuse,
    foreground: !reuse && foreground.has(id),
    get resources() {
      if (reuse) {
        const command = crossSeed(db).seedReceipt(id)?.command;
        if (!command) throw Error("Missing reuse operation");
        return ["grant" in command ? "work:" + command.grant.workId : targetLock(command.scope)];
      }
      const members = typedAll(db, sql<{item:string;work:string;format:string}>`
        SELECT i.id AS item,i.work_id AS work,i.format FROM lifecycle_acquisition_items m
        JOIN lifecycle_items i ON i.id=m.item_id WHERE m.acquisition_id=${id} AND m.reserved=1`);
      return [...new Set(members.map(r => targetLock(r)))];
    },
    get work(): Work {
      return reuse ? { kind: "reuse", id } :
        { kind: "acquisition", id, family: acquisitionFamily(db, id, families) };
    },
  };
}

export function lifecycleOperations(db: Database, familyIdentities: readonly FamilyIdentity[]) {
  const attempts = new AttemptStore(db);
  const familyFor = (id: string) => acquisitionFamily(db, id, familyIdentities);
  return {
    pending() {
      return typedAll(db, sql<{id:string;work:string}>`
        SELECT DISTINCT a.id,i.work_id AS work FROM lifecycle_acquisitions a
        JOIN operations o ON o.id='acquisition:'||a.id AND o.kind='acquisition'
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
        JOIN lifecycle_items i ON i.id=m.item_id WHERE a.status='open' AND o.status IN ('ready','waiting','running')`)
        .map(row=>({...row,family:familyFor(row.id)}));
    },
    started(id: string) {
      return !!typedGet(db,sql`SELECT 1 FROM lifecycle_engine_work WHERE acquisition_id=${id}`);
    },
    cancel(id: string) {
      attempts.finish(id, new Date().toISOString(), "cancelled");
    },
    finish(id: string, handoff: boolean) {
      attempts.finish(id, new Date().toISOString());
      if (handoff) projectContinuation(db, { familyIdentities }, id);
    },
  };
}

// A probe belongs to the operation already holding the lease. Keep only
// completed measurements, alongside any signal that raced the read. The
// normal transition clears this temporary state after inspection and staging.
export function inspectionCheckpoint(db: Database, claim: Claim, active: () => void) {
  const ops = operations(db);
  return {
    saved: JSON.parse(claim.state_json ?? "{}")?.measurements as Record<string, unknown> | undefined,
    save(revision: string, result: unknown) {
      immediateTransaction(db, active, () => {
        const cursor = JSON.parse(ops.get(claim.id)!.state_json ?? "{}");
        (cursor.measurements ??= {})[revision] = result;
        ops.checkpoint(claim, cursor);
      });
    },
  };
}

// The engine journal gives each search a unique turn within this operation.
// Keep its minimum network time even if a feed wake moves the runnable time.
export function searchCooldown(db: Database, claim: Claim, check: () => void) {
  const prior = JSON.parse(claim.state_json ?? "{}")?.searchHold;
  return (turn: number) => ({
    until: prior?.turn === turn ? prior.until : 0,
    save(until: number) {
      immediateTransaction(db, check, () => {
        const ops = operations(db);
        const latest = JSON.parse(ops.get(claim.id)!.state_json ?? "{}");
        ops.checkpoint(claim, { ...latest, searchHold: { turn, until } });
      });
    },
  });
}

// Only hints present on admission belong to this turn. A completion that
// races an inspection must survive the stale read and the next park.
export function lifecyclePolls(db: Database, claim: Claim, source?:string) {
  const ops = operations(db);
  const incoming = new Set(transferSignals(claim.state_json));
  const cursor=JSON.parse(claim.state_json ?? "{}");
  let publication=source && cursor.source===source && cursor.publicationSignal;
  return {
    next(wakes: readonly Wake[], turn: number) {
      return wakes.find(w => (w.why==="retry" && cursor.searchSignal===turn) ||
        (w.why==="publication-poll" && publication) ||
        (w.why === "transfer-poll" && incoming.has(w.subject)));
    },
    consume(wake: Wake) {
      if (wake.why==="retry") {
        const state=JSON.parse(ops.get(claim.id)!.state_json ?? "{}");
        if (!db.inTransaction || state.searchSignal!==cursor.searchSignal) throw Error("Changed search signal");
        delete state.searchSignal;
        delete cursor.searchSignal;
        ops.checkpoint(claim,state);
        return;
      }
      if (wake.why==="publication-poll") {
        const state=JSON.parse(ops.get(claim.id)!.state_json ?? "{}");
        if (!db.inTransaction || !publication || state.source!==source) throw Error("Changed publication signal");
        // A newer event may have arrived after this lease was granted.
        if (state.publicationSignal===publication) {
          delete state.publicationSignal;
          ops.checkpoint(claim,state);
        }
        publication=undefined;
        return;
      }
      if (!db.inTransaction || !incoming.delete(wake.subject) || !ownsTransfer(db,claim,wake.subject))
        throw Error("Transfer signal lost its registration");
      const raw = ops.get(claim.id)!.state_json;
      const pending = transferSignals(raw);
      if (!pending.includes(wake.subject)) throw Error("Changed transfer signal");
      ops.checkpoint(claim,{...JSON.parse(raw!),transferSignals:pending.filter(id => id!==wake.subject)});
    },
    park(step: Extract<Transition,{to:"waiting"}>) {
      const state = step.state;
      if (!state || typeof state!=="object" || Array.isArray(state)) return step;
      if (state.wake==="publication-poll" && source) {
        const current=JSON.parse(ops.get(claim.id)!.state_json ?? "{}");
        const signal=current.source===source && current.publicationSignal;
        return {...step,state:{...state,source,...(signal && {publicationSignal:signal})}};
      }
      const signals=transferSignals(ops.get(claim.id)!.state_json);
      if (!signals.length || typeof state.turn!=="number") return step;
      const polls=transferPolls(db,JSON.parse(claim.input_json).acquisitionId,state.turn);
      const pending=signals.filter(id=>polls.has(id));
      return pending.length ? {...step,state:{...state,transferSignals:pending}} : step;
    },
  };
}
