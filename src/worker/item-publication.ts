import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { Coverage, ItemCommand, ItemServices } from "../media/item-family";
import type { JobClaim } from "./job-operation";
import { baseline, checkBaseline, incumbents } from "./item-selection";

const publication = z.union([
  z.strictObject({ v:z.literal(2),versionId:z.string(),baseline }),
  z.strictObject({ v:z.literal(1),versionId:z.string(),baseline:baseline.optional(),
    sent:z.array(z.string()),pending:z.array(z.string()) }),
]);

export function complete(verified: string[], coverage: Coverage) {
  const ids = new Set(verified);
  return ids.size === verified.length && ids.size === coverage.length && coverage.every(c => ids.has(c.itemId));
}

// The staged version is the durable intent. Only the publisher can say
// which writes took effect before a crash; its search index can lag both ways.
export async function reconcilePublication(repo: BooksRepo, command: ItemCommand, services: ItemServices,
  claim: JobClaim, active: () => void) {
  const jobs = repo.itemJobs;
  const scope = jobs.scope(command,"reconcile");
  const receipt = publication.parse(JSON.parse(claim.state_json ?? "null"));
  const versionId = "version:" + command.id;
  const items = scope.items.map(item => item.id);
  if (receipt.versionId !== versionId || receipt.v === 1 &&
      [...receipt.sent,...receipt.pending].some(id => !items.includes(id)))
    throw new Error("Publication changed identity");
  const compared = receipt.baseline ?? incumbents(scope);
  const coverage = scope.items.filter(item => item.wanted)
    .map(({id:itemId}) => ({itemId,files:jobs.files(versionId,itemId)}));
  if (coverage.some(row => !row.files.length)) throw new Error("Incomplete staged publication");
  const wanted = new Set(coverage.map(row => row.itemId));
  function eligible() {
    const source = jobs.versionSource(versionId,command.id);
    repo.releaseHealth.assertEligible(source.key,source.infoHash);
  }
  function check() {
    active();
    const current = jobs.scope(command,"reconcile");
    checkBaseline(current,compared);
    if (current.items.some(item => item.wanted !== wanted.has(item.id)))
      throw new Error("Publication demand changed coverage");
    jobs.store.assertStaged(command.id,versionId);
  }
  async function submitted() {
    const ids = await services.submitted(versionId,items);
    check();
    if (ids.some(id => !items.includes(id))) throw new Error("Unexpected submitted item");
    return new Set(ids);
  }
  check();
  let accepted = await submitted();
  const obsolete = [...accepted].filter(id => !wanted.has(id));
  if (obsolete.length) {
    check();
    await services.retract(versionId,obsolete);
    check();
    accepted = await submitted();
    if ([...accepted].some(id => !wanted.has(id))) throw new Error("Retraction not verified");
  }
  const missing = coverage.filter(row => !accepted.has(row.itemId));
  if (missing.length) {
    check();
    eligible();
    await services.publish(versionId,missing);
    check();
  }
  const verified = coverage.length ? await services.verify(versionId,coverage) : [];
  if (!complete(verified,coverage)) throw new Error("Publication not verified");
  return () => {
    check();
    if (wanted.size) {
      eligible();
      jobs.store.activate(versionId,verified);
    } else jobs.store.cancelStaged(command.id,versionId);
    return {to:"done"} as const;
  };
}
