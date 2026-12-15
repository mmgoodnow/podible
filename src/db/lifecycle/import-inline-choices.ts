import type { Database } from "bun:sqlite";
import { AttemptStore } from "@podible/lifecycle/store";
import { z } from "zod";
import { choiceParts, orderedChoice, releaseChoice } from "../../media/item-family";
import { fingerprint, rankingId, rankings } from "../../media/ranking";
import { AcquisitionParts } from "./parts";

// Only the original array context predates reservations. A newer ranking
// with a missing choice is a broken link, never authority to recreate it.
const legacy = rankings(releaseChoice,z.array(z.unknown()));
const selection = z.object({
  cursor:rankingId, rankingId, position:z.number().int().nonnegative(),
  releaseId:z.string(), transferId:z.string(),
});

export function importInlineChoices(db:Database) {
  if (!db.inTransaction) throw new Error("Inline choice import requires a transaction");
  const active = db.query<{writer:number;attempt:string;version:string|null},[]>(`
    SELECT j.id AS writer,j.acquisition_id AS attempt,v.id AS version
    FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    LEFT JOIN lifecycle_versions v ON v.acquisition_id=a.id
    WHERE j.type='item_lifecycle' AND a.status='open'
      AND NOT EXISTS (SELECT 1 FROM jobs other WHERE other.acquisition_id=a.id AND other.id<>j.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_choices c WHERE c.owner_job_id=j.id)`);
  const state = db.query<{value_json:string},[string]>("SELECT value_json FROM app_state WHERE key=?");
  const bound = db.query(`SELECT 1 FROM lifecycle_acquisition_transfers t
    JOIN lifecycle_acquisition_releases r USING(acquisition_id)
    WHERE t.acquisition_id=? AND t.transfer_id=? AND r.release_id=?`);
  const attempts = new AttemptStore(db);
  const choices = new AcquisitionParts(db,() => {});
  for (const {writer,attempt,version} of active.all()) {
    const last = attempts.decisions(attempt).at(-1);
    if (last?.event !== "candidate-selected") continue;
    const ref = selection.safeParse(JSON.parse(last.reference)).data;
    if (!ref || ref.rankingId !== ref.cursor) continue;
    const saved = state.get("acquisition:ranking:"+ref.cursor);
    if (!saved) continue;
    const raw = JSON.parse(saved.value_json);
    if (!Array.isArray(raw?.context)) continue;
    const plan = legacy.decode(raw,ref.cursor,attempt);
    const selected = plan.attempts[plan.position];
    if (!selected?.additional || plan.first !== 0 || plan.position !== ref.position ||
        plan.baseline !== fingerprint(plan.context) || ref.releaseId !== selected.release.id ||
        ref.transferId !== selected.transfer.id) continue;
    const parts = choiceParts(selected);
    const attached = parts.map(p => !!bound.get(attempt,p.transfer.id,p.release.id));
    const count = attached.filter(Boolean).length;
    if (!count || attached.slice(0,count).includes(false) || (version && count !== parts.length)) continue;
    const {id} = orderedChoice(writer,plan.position);
    choices.start({id,owner:writer,offers:parts.map(p => p.release.id)});
    parts.slice(0,count).forEach(({release,transfer},position) => choices.bind({
      id,position,writer,offer:release.id,release:release.id,transfer:transfer.id,
    }));
    if (version) choices.linkVersion(id,writer,version);
  }
}
