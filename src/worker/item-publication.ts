import { resumePublication } from "@podible/engine/acquisition";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import { destinationResult, prepareActivation, publicationFiles } from "@podible/engine/activation";
import { fingerprint } from "../media/ranking";
import type { Coverage, ItemCommand, ItemServices } from "../media/item-family";
import type { JobClaim } from "./job-operation";
import type { PublicationWait } from "./publication-wait";
import { baseline, checkBaseline } from "./item-selection";

const publication = z.union([
  z.strictObject({ v:z.literal(4),versionId:z.string(),baseline,seal:z.string().length(64) }),
  // Unsealed inventory can only be retracted.
  z.strictObject({ v:z.literal(2),versionId:z.string(),baseline }),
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
  const coverage = jobs.versionFiles(version,items);
  const files = fingerprint([version,sources.length === 1 ? sources[0]!.source : sources,coverage]);
  const choice = repo.acquisitionParts.proof(version,"inline",sources.map(({source,fileIds}) => ({
    writer, release:source.key, transfer:source.transferId, nativeId:source.infoHash, files:fileIds,
  })));
  if (!choice) throw new Error("Publication changed: incomplete ordered choice");
  const seal = sources.length === 1 ? files : fingerprint([files,choice.id,writer]);
  const { bindings } = publicationFiles(coverage.map(({itemId,files}) => ({
    itemId, identity:seal, files:files.map(({id,path,sizeBytes}) => ({id,path,size:sizeBytes})),
  })));
  return { sources, coverage, seal, bindings };
}

// The staged version is the durable intent. Only the publisher can say
// which writes took effect before a crash; its search index can lag both ways.
export function reconcilePublication(repo: BooksRepo, writer:number, command: ItemCommand, services: ItemServices,
  claim: JobClaim, active: () => void, wait: PublicationWait, position?:(itemId:string)=>number) {
  const jobs = repo.itemJobs;
  const scope = jobs.scope(command,"reconcile",position);
  const receipt = publication.parse(wait.pending ?? JSON.parse(claim.state_json ?? "null"));
  const versionId = "version:" + command.id;
  const items = Object.freeze(scope.items.map(item => item.id));
  if (receipt.versionId !== versionId) throw new Error("Publication changed identity");
  return resumePublication({ items, assertActive:active, publish },receipt);

  async function publish(receipt:z.infer<typeof publication>) {
    const requested = (current: typeof scope) => current.items.filter(item => item.wanted).map(item => item.id);
    const wanted = requested(scope);
    let projection: ReturnType<typeof publicationSnapshot>;
    const done = {to:"done"} as const;
    const recheck = {to:"ready",stage:"verify",state:receipt} as const;
    return prepareActivation({
      assertActive:active,
      demand:{
        current() {
          const current = jobs.scope(command,"reconcile",position);
          checkBaseline(current,receipt.baseline);
          jobs.store.assertStaged(command.id,versionId);
          return requested(current);
        },
        retry:(): typeof recheck | typeof done => recheck,
      },
      batch:{
        scope:wanted,
        inventory:{
          seal: "seal" in receipt ? receipt.seal : "",
          read() {
            const staged = publicationSnapshot(repo,writer,command.id,versionId,items);
            wait.assertSeal(staged.seal);
            projection ??= {...staged,coverage:freezeCoverage(staged.coverage.filter(row => wanted.includes(row.itemId)))};
            return staged.seal;
          },
        },
      },
      bindings() {
        return projection.bindings.filter(row => wanted.includes(row.itemId));
      },
      eligible() {
        for (const {source} of projection.sources) repo.releaseHealth.assertEligible(source.key,source.infoHash);
      },
      publisher:{
        submit(ids) {
          const missing = projection.coverage.filter(row => ids.includes(row.itemId));
          Object.freeze(missing);
          return services.publish(versionId,missing);
        },
        receipts:{
          scope:items,
          submitted:() => services.submitted(versionId,items),
          retract:ids => services.retract(versionId,ids),
          cancel() {
            jobs.store.cancelStaged(command.id,versionId);
            return done;
          },
        },
      },
      subscribe() {
        const check = wait.begin("publication:" + versionId, receipt, projection.seal);
        return () => check.pending("Publication not verified");
      },
      async verify(bindings) {
        const proof = await services.verify(versionId,projection.coverage);
        return destinationResult(bindings,proof === "pending" || Array.isArray(proof) ? proof : false);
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
    });
  }
}
