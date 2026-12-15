import { createHash } from "node:crypto";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily, type Selection } from "../media/item-family";

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
const cursor = z.strictObject({
  v:z.literal(2), baseline, attempts:selection.array(), position:z.number().int().nonnegative(),
});
export type Cursor = z.infer<typeof cursor>;
const legacy = z.strictObject({ v:z.literal(1), choice:selection });

export function incumbents(scope: ItemScope) {
  return scope.items.map(({id,format,policyKey,active}) => ({id,format,policyKey,active}));
}

export function checkBaseline(scope: ItemScope, expected: Cursor["baseline"]) {
  if (JSON.stringify(incumbents(scope)) !== JSON.stringify(expected) ||
      scope.items.some(item => (scope.action === "initial") !== (item.active === null)))
    throw new Error("Candidate comparison baseline changed");
}

export function fingerprint(plan: Cursor) {
  return createHash("sha256").update(JSON.stringify(plan)).digest("hex");
}

function distinct(options: Selection[]) {
  const releases = new Set<string>(), transfers = new Set<string>();
  return options.filter(({release,transfer}) => {
    const key = JSON.stringify([transfer.clientId,transfer.nativeId]);
    if (releases.has(release.id) || transfers.has(key)) return false;
    releases.add(release.id);
    transfers.add(key);
    return true;
  });
}

export async function selectionPlan(jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: {stage:string; state_json:string|null}): Promise<Cursor> {
  const last = jobs.store.lastDecision(command.id);
  const discovering = claim.stage === "discover";
  if (discovering && claim.state_json === null && !last) {
    const offers = selection.array().parse(await services.discover(scope));
    const ranked = resolveReleaseIndexes(offers,family.rank(scope,offers).map(offer => offers.indexOf(offer)));
    return { v:2, baseline:incumbents(scope), attempts:distinct(ranked), position:0 };
  }
  const raw = JSON.parse(claim.state_json ?? "null");
  // A pre-cutover job knows exactly one selection. Never invent alternatives
  // after an external registration may already have been submitted.
  if (!last && !discovering && raw?.v === 1) {
    const { choice } = legacy.parse(raw);
    jobs.assertSelection(command.id,choice);
    return { v:2, baseline:incumbents(scope), attempts:[choice], position:0 };
  }
  const parsed = cursor.safeParse(raw);
  if (!parsed.success || !last || last.event !== (discovering ? "candidate-rejected" : "candidate-selected") ||
      last.cursor !== fingerprint(parsed.data)) throw new Error("Mismatched selection checkpoint");
  const plan = parsed.data;
  if (!discovering) jobs.assertSelection(command.id,plan.attempts[plan.position]!);
  return plan;
}
