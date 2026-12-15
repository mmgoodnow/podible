import { decisionEvents, decisionOwner } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { cancelledExecution, executionJoin, liveExecution } from "../execution-link";
import { bookRankings } from "../../media/book-ranking";
import { rankingId as ranking } from "../../media/ranking";
import { releaseOfferFromResult } from "../../media/release-offer";
import { AcquisitionParts } from "./parts";

const decision = z.enum(["parent","child","stop"]);
const prefix = "recover:choices:";

// Older successors predate explicit reservations. A wrong-file repair still
// owns the handoff even though it deliberately omits the unused ranking.
function importDecisions(db: Database) {
  const rows = db.query<{
    key:string; saved:string|null; successor:number|null; kind:string|null; remaining:string|null;
  },[string]>(`
    WITH keys(key) AS (
      SELECT key FROM app_state WHERE key GLOB ?1
      UNION SELECT dedupe_key FROM jobs WHERE dedupe_key GLOB ?1
    )
    SELECT k.key,s.value_json AS saved,j.id AS successor,j.type AS kind,
      j.payload_json ->> '$.remainingChoices' AS remaining
    FROM keys k LEFT JOIN app_state s ON s.key=k.key LEFT JOIN jobs j ON j.dedupe_key=k.key`);
  const insert = db.query(`INSERT INTO lifecycle_choice_recovery(ranking_id,decision,successor_job_id)
    VALUES(?,?,?)`);
  for (const row of rows.iterate(prefix+"*")) {
    const id = ranking.parse(row.key.slice(prefix.length));
    const owner = row.saved === null ? "child" : decision.parse(JSON.parse(row.saved));
    if (row.successor !== null && (owner !== "child" || row.kind !== "acquire" ||
        (row.remaining !== null && row.remaining !== id))) throw new Error("Conflicting recovery successor");
    insert.run(id,owner,row.successor);
  }
}

type Delegate = {
  choice:string; remaining:string|null; selected:string|null; parent:number|null; book:number;
  complete:number;
};

// A returning search can inherit a live delegate and pin the next add before
// creating any writer of its own. Prove the whole edition, not just that add.
function* pendingChoices(db: Database) {
  const parts = new AcquisitionParts(db,() => {});
  const rows = db.query<{
    parent:number; item:string; media:string; receipt:string; selected:string|null;
  },[]>(`
    SELECT j.id AS parent,m.item_id AS item,s.key AS media,s.value AS receipt,
      (SELECT reference ->> '$.rankingId' FROM lifecycle_events
        WHERE ${decisionEvents} AND (${decisionOwner})=+j.acquisition_id AND item_id=m.item_id
        ORDER BY sequence DESC LIMIT 1) AS selected
    FROM jobs j ${executionJoin}
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open'
    JOIN json_each(o.state_json) s ON s.key IN ('audio','ebook') AND s.type='object'
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.reserved=1
      AND m.item_id=s.key || ':' || j.book_id
    WHERE j.type='acquire' AND a.id='discovery:' || j.id AND o.state_json ->> '$.book'=j.book_id
      AND (${liveExecution(db)}) IS NOT NULL AND o.status IN ('ready','running','waiting','failed')`);
  const read = db.query<{value_json:string},[string]>("SELECT value_json FROM app_state WHERE key='acquisition:ranking:' || ?");
  const pending = z.object({
    rankingId:ranking, approved:z.object({position:z.number().int().nonnegative(),remainingChoices:ranking}),
    adding:z.object({part:z.number().int().nonnegative(),key:z.string(),cache:z.object({infoHash:z.string()})}),
  });
  for (const row of rows.iterate()) {
    const receipt = pending.safeParse(JSON.parse(row.receipt)).data;
    if (!receipt) continue;
    const {rankingId:id,approved,adding} = receipt;
    if (id !== approved.remainingChoices || (row.selected !== null && row.selected !== id)) continue;
    const raw = read.get(id);
    if (!raw) continue;
    const plan = bookRankings.decode(JSON.parse(raw.value_json),id,"discovery:"+row.parent);
    if (!plan.current || plan.position !== plan.first + approved.position) continue;
    const {selection} = plan.current;
    if (selection.parts.length < 2 || selection.parts.some(part => part.mediaType !== row.media)) continue;
    const offers = selection.parts.map(releaseOfferFromResult);
    const add = offers[adding.part];
    if (!add || add.key !== adding.key || (add.infoHash && add.infoHash.toLowerCase() !== adding.cache.infoHash)) continue;
    const group = parts.match(row.item,offers.map(offer => offer.key));
    if (group) yield {choice:group.id, id, parent:row.parent};
  }
}

export function importRecovery(db: Database, added?: ReadonlySet<string>) {
  if (!db.inTransaction) throw new Error("Recovery import requires a transaction");
  if (!added) importDecisions(db);

  // Scope selection evidence to the exact format and handoff. A subsequent
  // decision from the same search may already describe a different edition.
  const delegates = db.query<Delegate,[]>(`
    SELECT p.choice_id AS choice,j.book_id AS book,j.payload_json ->> '$.remainingChoices' AS remaining,
      h.previous_job_id AS parent,o.status IS 'done' AS complete,
      (SELECT reference ->> '$.rankingId' FROM lifecycle_events
        WHERE ${decisionEvents} AND (${decisionOwner})='discovery:' || h.previous_job_id
          AND item_id=h.item_id AND sequence<=h.through_sequence
        ORDER BY sequence DESC LIMIT 1) AS selected
    FROM lifecycle_choice_parts p JOIN jobs j ON j.id=p.writer_job_id ${executionJoin}
    LEFT JOIN lifecycle_job_handoffs h ON h.job_id=j.id
    WHERE p.role='delegate' AND j.type='download' ORDER BY p.choice_id,j.id`);
  // Offline conversion has no historic handoffs. Both generations of private
  // rankings identify their discovery job, even when the saved tail is empty.
  const source = db.query<{id:number; cancelled:number; legacy:number},[string,number,number|null]>(`
    SELECT j.id,${cancelledExecution(db)} AS cancelled,
      EXISTS(SELECT 1 FROM app_state WHERE key='release-selection:book:' || ?1) AS legacy
    FROM jobs j ${executionJoin}
    WHERE j.type='acquire' AND j.book_id=?2 AND j.acquisition_id='discovery:' || j.id
      AND j.acquisition_id=coalesce(
        (SELECT value_json ->> '$.acquisitionId' FROM app_state WHERE key='acquisition:ranking:' || ?1),
        (SELECT 'discovery:' || (value_json ->> '$.sourceJob') FROM app_state WHERE key='release-selection:book:' || ?1),
        'discovery:' || ?3)`);
  const decided = db.query("SELECT 1 FROM lifecycle_choice_recovery WHERE ranking_id=?");
  // A survivor could already have queued the replacement using its old
  // ranking before the new coordinator finished submitting the group.
  // Carry that one job forward only if it started after the returning
  // search and holds the same item. Do not rewrite its private checkpoint.
  const inherit = db.query(`UPDATE lifecycle_choice_recovery SET ranking_id=?1
    WHERE ranking_id=?2 AND decision='child' AND choice_id IS NULL
      AND successor_job_id>?3 AND EXISTS (
        SELECT 1 FROM jobs j JOIN lifecycle_acquisition_items i USING(acquisition_id)
        JOIN lifecycle_version_items v USING(item_id)
        JOIN lifecycle_choices c ON c.version_id=v.version_id
        WHERE j.id=successor_job_id AND c.id=?4
      )`);
  const bind = db.query(`INSERT INTO lifecycle_choice_recovery(ranking_id,choice_id,coordinator_job_id)
    VALUES(?,?,?) ON CONFLICT(ranking_id) DO UPDATE SET
      choice_id=excluded.choice_id,coordinator_job_id=excluded.coordinator_job_id
    WHERE choice_id IS NULL`);
  type Candidate = { id:string; parent:number|null; superseded:boolean };
  const choices = new Map<string,Candidate>();
  function consider(choice:string, {id,parent,superseded}:Candidate) {
    const prior = choices.get(choice);
    if (prior?.id === id) {
      if (prior.parent !== null && parent !== null && prior.parent !== parent)
        throw new Error("Ambiguous recovery coordinator");
      prior.parent ??= parent;
      prior.superseded &&= superseded;
      return;
    }
    if (prior) {
      // A returning reader can keep a live volume from a cancelled search.
      // Never discard a decision or elect a winner just by writer order.
      if (!prior.superseded || !prior.parent || !parent || parent <= prior.parent)
        throw new Error("Ambiguous recovery ranking");
      if (decided.get(prior.id) && (decided.get(id) || !inherit.run(id,prior.id,parent,choice).changes))
        throw new Error("Conflicting recovery successors");
    }
    choices.set(choice,{id,parent,superseded});
  }
  for (const row of delegates.iterate()) {
    if (added && !added.has(row.choice)) continue;
    if (row.remaining === null && row.selected === null) continue;
    const id = ranking.parse(row.remaining ?? row.selected);
    const origin = source.get(id,row.book,row.parent);
    if ((row.parent !== null && origin?.id !== row.parent) ||
        (row.selected !== null && row.selected !== id && !origin?.legacy))
      throw new Error("Mismatched recovery ranking");
    consider(row.choice,{id,parent:origin?.id ?? null,superseded:!!origin?.cancelled || !!row.complete});
  }
  if (!added) {
    for (const {choice,id,parent} of pendingChoices(db)) consider(choice,{id,parent,superseded:false});
  }
  for (const [choice,{id,parent}] of choices) {
    if (!bind.run(id,choice,parent).changes) throw new Error("Ambiguous recovery choice");
  }
}
