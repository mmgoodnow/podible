import { z } from "zod";
import type { BooksRepo } from "../repo";
import { destinationResult, prepareActivation } from "@podible/engine/activation";
import { fingerprint } from "../media/ranking";
import type { Coverage, ItemCommand, ItemServices } from "../media/item-family";
import type { JobClaim } from "./job-operation";
import type { PublicationWait } from "./publication-wait";
import { baseline, checkBaseline, incumbents } from "./item-selection";

const publication = z.union([
  z.strictObject({ v:z.literal(4),versionId:z.string(),baseline,seal:z.string().length(64) }),
  z.strictObject({ v:z.literal(3),versionId:z.string(),baseline,seal:z.string().length(64) }),
  z.strictObject({ v:z.literal(2),versionId:z.string(),baseline }),
  z.strictObject({ v:z.literal(1),versionId:z.string(),baseline:baseline.optional(),
    sent:z.array(z.string()),pending:z.array(z.string()) }),
]);

// Publisher adapters must not change the bindings being proved, including
// the order of files within a track or a file shared by multiple tracks.
function freezeCoverage(coverage: Coverage) {
  for (const row of coverage) {
    for (const file of row.files) Object.freeze(file);
    Object.freeze(row.files);
    Object.freeze(row);
  }
  Object.freeze(coverage);
  return coverage;
}

// Keep one seal for the full staged version, including members temporarily
// withdrawn. A change in demand can shrink the projection, not rewrite files.
export function publicationSnapshot(repo:BooksRepo, writer:number, acquisition:string, version:string, items:readonly string[]) {
  const jobs = repo.itemJobs;
  const sources = jobs.store.versionSources(version,acquisition);
  const source = sources[0]!.source;
  const coverage = jobs.versionFiles(version,items);
  if (coverage.some(row => !row.files.length)) throw new Error("Incomplete staged publication");
  const prior = fingerprint([version,sources.length === 1 ? source : sources,coverage]);
  const choice = repo.acquisitionParts.proof(version,"inline",sources.map(({source,fileIds}) => ({
    writer, release:source.key, transfer:source.transferId, nativeId:source.infoHash, files:fileIds,
  })));
  if (!choice) throw new Error("Publication changed: incomplete ordered choice");
  if (sources.length === 1) return { source, sources, coverage, seal:prior, prior };
  return { source, sources, coverage, seal:fingerprint([prior,choice.id,writer]), prior };
}

// The staged version is the durable intent. Only the publisher can say
// which writes took effect before a crash; its search index can lag both ways.
export async function reconcilePublication(repo: BooksRepo, writer:number, command: ItemCommand, services: ItemServices,
  claim: JobClaim, active: () => void, wait: PublicationWait, position?:(itemId:string)=>number) {
  const jobs = repo.itemJobs;
  const scope = jobs.scope(command,"reconcile",position);
  const receipt = publication.parse(wait.pending ?? JSON.parse(claim.state_json ?? "null"));
  const versionId = "version:" + command.id;
  const items = Object.freeze(scope.items.map(item => item.id));
  if (receipt.versionId !== versionId || receipt.v === 1 &&
      [...receipt.sent,...receipt.pending].some(id => !items.includes(id)))
    throw new Error("Publication changed identity");
  const compared = receipt.baseline ?? incumbents(scope);
  const wanted = new Set(scope.items.filter(item => item.wanted).map(item => item.id));
  let projection: ReturnType<typeof publicationSnapshot>;
  let binding: string;
  const eligible = () => {
    for (const {source} of projection.sources) repo.releaseHealth.assertEligible(source.key,source.infoHash);
  };
  const done = {to:"done"} as const;
  const recheck = {to:"ready",stage:"verify",state:receipt} as const;
  const demandChanged = () => {
    active();
    const current = jobs.scope(command,"reconcile",position);
    checkBaseline(current,compared);
    jobs.store.assertStaged(command.id,versionId);
    return current.items.some(item => item.wanted !== wanted.has(item.id));
  };
  const commit = await prepareActivation({
    batch:{
      scope:[...wanted],
      inventory:{
        // A pre-seal receipt can authorize withdrawal cleanup, never promotion.
        seal: "seal" in receipt ? receipt.seal : "",
        read() {
          const staged = publicationSnapshot(repo,writer,command.id,versionId,items);
          wait.assertSeal(staged.seal);
          const coverage = staged.coverage.filter(row => wanted.has(row.itemId));
          projection ??= {...staged,coverage:freezeCoverage(coverage)};
          // Older seals cover only file origins. Pin the full choice during verification.
          binding = staged.seal;
          return receipt.v === 3 ? staged.prior : staged.seal;
        },
      },
    },
    assertActive() {
      if (demandChanged()) throw new Error("Publication demand changed coverage");
    },
    bindings() {
      return projection.coverage.map(row => ({itemId:row.itemId,identity:binding}));
    },
    eligible,
    publisher:{
      submit(ids) {
        const missing = projection.coverage.filter(row => ids.includes(row.itemId));
        Object.freeze(missing);
        return services.publish(versionId,missing);
      },
      receipts:{
        scope:items, wanted:[...wanted],
        submitted:() => services.submitted(versionId,items),
        retract:ids => services.retract(versionId,ids),
        cancel() {
          jobs.store.cancelStaged(command.id,versionId);
          return done;
        },
      },
    },
    async verify(bindings) {
      // On resume the publisher may already have every binding, skipping submit.
      eligible();
      const check = wait.begin("publication:" + versionId, receipt, projection.seal);
      const proof = await services.verify(versionId,projection.coverage);
      if (demandChanged()) throw new Error("Publication demand changed coverage");
      if (proof === "pending") return check.pending("Publication not verified");
      return destinationResult(bindings,Array.isArray(proof) ? proof : false);
    },
    unverified() { throw new Error("Publication not verified"); },
    promote(verified) {
      repo.transaction(() => {
        const first = verified.filter(item => !jobs.store.item(item).active);
        jobs.store.activate(versionId,verified);
        if (first.length) repo.notifications.delivery.fulfilled("items:" + versionId,
          { title:"Available in Podible",message:command.workId },
          first.map(item => ({item,title:item})),"Podible");
      });
      return done;
    },
  }).catch(error => {
    // A valid scope change invalidates the old observation, not the job.
    // Never use the last failure allowance to handle a withdrawal.
    if (demandChanged()) return () => recheck;
    throw error;
  });
  return () => demandChanged() ? recheck : commit();
}
