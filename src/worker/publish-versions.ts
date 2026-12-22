import { publicationFiles, publicationSubset } from "@podible/engine/activation";
import type { Coverage, ItemScope } from "@podible/engine/item";
import type { LifecycleStore } from "@podible/lifecycle/store";
import type { AcquisitionParts } from "../db/lifecycle/parts";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { publishProjection } from "../media/publication";
import { z } from "zod";
import { fingerprint } from "../media/ranking";
import { RejectedRelease } from "@podible/engine/acquisition";
import { fileClaims } from "@podible/engine/rules";
import { assessChoice, inspectRegisteredMembers, type Assessment } from "./member-import";
import type { CompletedChoice, OrderedOffers } from "./ordered-transfer";
import { baseline, checkBaseline, type Candidates } from "./ordered-selection";
import type { admission } from "./selection";

type Evidence = {
  itemJobs: Pick<ItemJobs,"versionFiles"> & { store: Pick<LifecycleStore,"versionSources"> };
  acquisitionParts: Pick<AcquisitionParts,"proof">;
};
const receiptSchema = z.strictObject({
  v:z.literal(4),versionId:z.string(),baseline,seal:z.string().regex(/^[a-f0-9]{64}$/),
});

// Keep one seal for the full staged version, including members temporarily
// withdrawn. A change in demand can shrink the projection, not rewrite files.
export function publicationSnapshot(repo: Evidence, writer:number, acquisition:string, version:string, items:readonly string[]) {
  const jobs = repo.itemJobs;
  const sources = jobs.store.versionSources(version,acquisition);
  const coverage = jobs.versionFiles(version,items);
  const files = fingerprint([version,sources.length === 1 ? sources[0]!.source : sources,coverage]);
  const choice = repo.acquisitionParts.proof(version,sources.map(({source,fileIds}) => ({
    writer, release:source.key, transfer:source.transferId, nativeId:source.infoHash, files:fileIds,
  })));
  if (!choice) throw new Error("Publication changed: incomplete ordered choice");
  const seal = sources.length === 1 ? files : fingerprint([files,choice.id,writer]);
  const { bindings } = publicationFiles(coverage.map(({itemId,files}) => ({
    itemId, identity:seal, files:files.map(({id,path,sizeBytes}) => ({id,path,size:sizeBytes})),
  })));
  return { sources, coverage, seal, bindings };
}

type Receipt = z.infer<typeof receiptSchema>;
type Stage = Omit<Parameters<LifecycleStore["stage"]>[0], "versionId" | "acquisitionId">;
export type Staging = {
  stage(evidence:Stage, choice?:string):void;
  staged(receipt:Receipt):void;
};

type Destination = Assessment & {
  acquisitionId:string;
  transaction:Parameters<typeof admission>[0]["transaction"];
  inspection:Parameters<typeof inspectRegisteredMembers>[0];
  assertDownload(part:CompletedChoice["choice"]["parts"][number]):void;
  assertPrefix:Candidates["assertPrefix"];
  publication:Pick<Publication,"assertEligible"|"snapshot">;
  staging:Staging;
};
export function orderedDestination(input:Destination,offers:OrderedOffers) {
  const {subject,acquisitionId,publication,inspection} = input;
  const {items} = subject;
  const versionId = "version:"+acquisitionId;
  return {
    async inspect({choice,sources}:CompletedChoice) {
      const parts = [];
      for (const [index,part] of choice.parts.entries()) {
        const files = await inspectRegisteredMembers(inspection,part,sources[index]!,()=>{
          offers.guard();
          input.assertDownload(part);
        });
        parts.push({transferId:part.transfer.id,releaseId:part.release.id,files});
      }
      const files = parts.flatMap(part=>part.files);
      const claim = fileClaims(items,files,file=>file.id,{multipart:true});
      // Registered publishers use the item key as their durable receipt key.
      // A policy cannot redirect one item's staged grant onto a sibling.
      const coverage = claim.complete(subject.coverage(files,input.family.sources.inventory(files)).map(row=>{
        const itemId = subject.publication(row.itemId,row.itemId,input.family.sources.destination(row.itemId));
        if (itemId!==row.itemId) throw Error("Publisher changed the registered item identity");
        return {itemId,fileIds:row.fileIds};
      }));
      const assignment = claim.sources(parts);
      if (assignment.unused) return new RejectedRelease("coverage",assignment.unused.releaseId);
      return assessChoice(input,choice,coverage) ?? {
        transferId:parts[0]!.transferId,releaseId:parts[0]!.releaseId,items:coverage,
        sources:parts.length>1 ? assignment.sources : undefined,
      };
    },
    async claim(evidence:Stage) {
      return input.transaction(()=>{
        offers.guard();
        const {plan} = offers;
        const parts = offers.current();
        if (parts.length>1) input.assertPrefix(parts,parts.length-1,plan.ordered);
        for (const part of parts) {
          input.assertDownload(part);
          publication.assertEligible(part.release.id,part.transfer.nativeId);
        }
        input.staging.stage(evidence,plan.ordered?.id);
        const {seal} = publication.snapshot(items);
        const receipt:Receipt = {v:4,versionId,baseline:plan.baseline,seal};
        input.staging.staged(receipt);
        return receipt;
      });
    },
  };
}

export type Publication = {
  active():void;
  scope():ItemScope;
  check(expected?:string):ReturnType<LifecycleStore["assertStaged"]>;
  snapshot(items:readonly string[]):ReturnType<typeof publicationSnapshot>;
  assertEligible(key:string,hash:string):void;
  commit(write:()=>void):void;
  verifyWindow<T>(receipt:Receipt,failure:string,
    attempt:(subscribe:()=>{scan:boolean;pending():never})=>Promise<T|false>):Promise<T>;
  submitted(items:readonly string[]):Promise<string[]>;
  retract(ids:readonly string[]):Promise<void>;
  cancel():void;
  publish(coverage:Coverage):Promise<void>;
  verify(coverage:Coverage):Promise<string[]|"pending">;
  activate(ids:readonly string[],baseline:Receipt["baseline"]):string[];
  approveCopies():void;
  notify(first:string[]):void;
};

export function orderedPublisher(publication:Publication) {
  const {active,scope:read} = publication;
  return {async publish(raw:unknown) {
    const receipt = receiptSchema.parse(raw);
    const {version,wanted} = publication.check();
    if (receipt.versionId!==version) throw Error("Publication changed identity");
    const items = Object.freeze(read().items.map(item=>item.id));
    const done = "done" as const, failure = "Publication not verified";
    await publishProjection<ReturnType<typeof publicationSnapshot>,typeof done,void>({
        verification:attempt=>publication.verifyWindow(receipt,failure,attempt),
        batch:{scope:wanted},assertActive:active,failure,
        transaction:publication.commit,
        current() {
          checkBaseline(read(),receipt.baseline);
          return publication.check(version).wanted;
        },
        evidence() {
          const value = publication.snapshot(items);
          return {bindings:value.bindings,value,seal:value.seal};
        },
        seal:receipt.seal,
        eligible({sources}) {
          for (const {source} of sources) publication.assertEligible(source.key,source.infoHash);
        },
        receipts:{
          scope:items,submitted:()=>publication.submitted(items),
          retract:publication.retract,
          cancel(){ publication.cancel(); return done; },
        },
        submit:({coverage},ids)=>publication.publish(publicationSubset(coverage,ids)),
        verify:({coverage},ids)=>publication.verify(publicationSubset(coverage,ids)),
        promote(verified) {
          const first = publication.activate(verified,receipt.baseline);
          publication.approveCopies();
          if (first.length) publication.notify(first);
          return done;
        },
    });
    return done;
  }};
}
