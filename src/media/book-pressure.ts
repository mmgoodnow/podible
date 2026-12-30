import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { bookJobs } from "@podible/application/formats";
import type { RetentionRepo } from "./retention-repo";
import { createHash, randomUUID } from "node:crypto";
import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { ItemServices } from "./item-family";
import {finalizedCanonicalObject} from "./canonical-download";
import { removalFileId } from "@podible/lifecycle/evictions";
import {managedSeedWitness,seedWitness} from "./pressure-seeds";
import {originalProof,refreshFinalization} from "./eviction-files";
import { assessRemoval } from "./retention";
import { auditPressurePage, holdingUsage, pastRequestGrace, type PressureSource } from "@podible/engine/retention";
import { bookContentRoot, type bookViewEntries } from "../library/book-storage";
import { adoptedFilePath, adoptedRecordName, adoptedRecordSchema, matchesIdentity } from "./storage-paths";
import { observeRecoveryView, recoveryDirectory, recoveryJson, type RecoveryMount } from "./recovery-filesystem";
import { freezeRemoval, matchesRetentionFile, observeObject, observeRetentionDisk, retentionDigest, unknownAllocation, verifiedAllocation } from "./retention-filesystem";
import { physicalRemovalFile, type ObservedFile } from "./retention-policy-types";
import type { RetentionAdapters } from "./retention-policy";
import { type EvictionPolicy, retireLinks } from "./eviction";
import { withPublicationLock } from "./publication";

const edition = z.object({
  id:z.string().uuid(), createdAt:z.string().datetime(), intentRevision:z.number().int().positive(),
  reason:z.literal("Free disk space after book use"),
  item:z.string().regex(/^(audio|ebook):[1-9]\d*$/), version:z.string().regex(/^book:[1-9]\d*$/),
  book:z.number().int().positive(), publisher:z.string().nullable(), latest:z.string().datetime(),
  contentId:z.string().uuid(), device:z.string().regex(/^\d+$/),
  files:z.array(physicalRemovalFile.refine(f=>adoptedFilePath.test(f.relativePath))).min(1).max(20),
  views:z.array(z.object({relativePath:z.string(),contentRelativePath:z.string()})).min(1).max(20),
}).strict();
const member = z.object({item:z.string().min(1),publisher:z.string().nullable(),latest:z.string().datetime(),
  intentRevision:z.number().int().positive(),ids:z.array(removalFileId).min(1)});
const schema = z.union([edition,edition.pick({id:true,createdAt:true,intentRevision:true,contentId:true,device:true}).extend({
  reason:z.literal("Free disk space after use"),family:z.string().min(1),version:z.string().min(1),item:z.string().min(1),
  fingerprint:z.string(),members:z.array(member).min(1),files:z.array(physicalRemovalFile.extend({id:removalFileId})).min(1).max(20),
}).strict()]);
type Plan = z.infer<typeof schema>;
type Context = {
  active(): void;
  libraryRoot(): string;
  bookEntries(root: string): ReturnType<typeof bookViewEntries>;
  testingBook(id: number): boolean;
  cursor(family?: string): number | string | null;
  advanceCursor(family: string | undefined, next: number | string): void;
  reserveHolding(plan: Plan, selections: Parameters<RetentionRepo["reserveRemoval"]>[4]["selections"], verify: () => void): void;
  retention: Pick<RetentionRepo, "get" | "holding" | "observe" | "publishedVersions" | "removalFence"> & {
    removals: Pick<RetentionRepo["removals"], "read">;
    journal: Pick<RetentionRepo["journal"], "bookBusy" | "editions" | "selection" | "restore">;
  };
  usage: ItemJobs["store"]["usage"];
  versionFiles: ItemJobs["versionFiles"];
  recordings?: {
    families:readonly {family:string;items:readonly string[]}[];
    verify(root:string, version:string, item:string, publisher:string,
      rows:NonNullable<ReturnType<RetentionRepo["holding"]>>["rows"]):Promise<void>;
  };
  publisher?: Parameters<typeof seedWitness>[0] & Pick<ItemServices, "submitted" | "publish" | "verify" | "retract">;
};
const key = ({item}:Pick<Plan,"item">) => ({namespace:"item",id:item});
function members(plan:Plan) {
  return "members" in plan ? plan.members : [{...plan,ids:plan.files.map(f=>f.id)}];
}
type Edition = ReturnType<Context["retention"]["journal"]["editions"]>[number];
export type HoldingEvidence = {
  family: string;
  publisher: NonNullable<Context["publisher"]> | null;
  recording?: Context["recordings"];
  page(): {entries: (Edition | {version:string})[]; advance():void} | undefined;
};

export function editionEvidence(ctx:Context, family:string):HoldingEvidence {
  return {family, publisher:null, page() {
    const after = Number(ctx.cursor() ?? 0);
    const entries = ctx.retention.journal.editions(after);
    if (!entries.length && !after) return;
    return {entries, advance:() => ctx.advanceCursor(undefined,entries.length===20 ? entries.at(-1)!.id : 0)};
  }};
}

export function orderedEvidence(ctx:Context, family:string):HoldingEvidence {
  const recording=ctx.recordings?.families.some(c=>c.family===family) ? ctx.recordings : undefined;
  if (!recording && !ctx.publisher) throw Error("Missing item storage");
  return {family, recording, publisher:recording ? null : ctx.publisher!, page() {
    const after = String(ctx.cursor(family) ?? "");
    const entries = ctx.retention.publishedVersions(family,after);
    if (!entries.length && !after) return;
    return {entries, advance:() => ctx.advanceCursor(family,entries.length===20 ? entries.at(-1)!.version : "")};
  }};
}
function mount(ctx:Context,{publisher,recording}:HoldingEvidence):RecoveryMount {
  const contentRoot = publisher ? publisher.storage.contentRoot : bookContentRoot(ctx.libraryRoot());
  const viewRoot = publisher || recording ? contentRoot : path.dirname(path.dirname(contentRoot));
  if (!recoveryDirectory(contentRoot)) throw Error("Missing storage");
  const contentId = z.object({id:z.string().uuid()}).parse(recoveryJson(path.join(contentRoot,".podible-content.json"))).id;
  if (!publisher && !recording && z.object({contentId:z.string()}).parse(recoveryJson(path.join(viewRoot,".podible-view.json"))).contentId!==contentId)
    throw Error("Book mount changed");
  return {root:viewRoot,viewRoot,contentRoot,contentId,state:"verified",reason:"Verified storage",evidence:contentId};
}

function owned(root:string,file:Plan["files"][number]) {
  const source = path.join(root,file.relativePath);
  if (!recoveryDirectory(path.dirname(source))) return false;
  const record = adoptedRecordSchema.parse(recoveryJson(path.join(path.dirname(source), adoptedRecordName)));
  return path.basename(source) === record.name && matchesIdentity({
    dev: file.device, ino: file.inode, size: file.sizeBytes, mtimeNs: file.mtimeNs,
  }, record);
}

function fingerprint(value:unknown) {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

function current(ctx:Context,source:HoldingEvidence,plan:Plan,root:string,committed:boolean,expected="family" in plan ? plan.fingerprint : undefined) {
  const { retention: { journal } } = ctx;
  for (const row of members(plan))
    if (ctx.usage(row.item,plan.version).latest!==row.latest) throw Error("Usage changed");
  const holding = ctx.retention.holding(source.family,plan.version,"book" in plan ? plan : undefined,committed);
  if (!holding || (expected!==undefined && fingerprint(holding)!==expected)) throw Error("Removal inventory changed");
  if ("family" in plan) {
    if ((source.recording && !source.recording.families.some(c=>c.family===source.family &&
        plan.members.every(m=>c.items.includes(m.item)))) ||
        plan.members[0]?.item!==plan.item || plan.members[0].intentRevision!==plan.intentRevision ||
        plan.members.length!==new Set(holding.rows.map(r=>r.item)).size ||
        plan.files.length!==new Set(holding.rows.map(r=>r.id)).size ||
        holding.rows.some(row=>!plan.members.some(m=>m.item===row.item && m.ids.includes(row.id)) ||
          !plan.files.some(f=>f.id===row.id && path.join(root,f.relativePath)===row.path &&
            f.sizeBytes===row.size && f.device===plan.device))) throw Error("Removal inventory changed");
    return holding;
  }
  const files = holding.rows;
  if (!plan.item.endsWith(":"+plan.book) || ctx.testingBook(plan.book) || journal.bookBusy(plan.book) ||
      files.length!==plan.files.length || files.some((entry,index)=>{
        const file = plan.files[index]!;
        return file.device!==plan.device || entry.path!==path.join(root,file.relativePath) ||
          entry.size!==file.sizeBytes || !owned(root,file);
      })) throw new Error("Book removal evidence changed");
}

export function holdingPolicy(ctx:Context,id:string,adapters:RetentionAdapters,
  sources:ReadonlyMap<string,HoldingEvidence>):EvictionPolicy {
  const { retention: { journal } } = ctx;
  const reservation = ctx.retention.removals.read(id,schema,key);
  if (!reservation) throw Error("Missing removal");
  const {plan} = reservation, resource = key(plan), rows = members(plan);
  // Only the strict edition wire schema predates a stored family id.
  const source = sources.get("family" in plan ? plan.family : bookJobs.rootId);
  if (!source || ("family" in plan) !== !!(source.publisher || source.recording)) throw Error("Mismatched removal family");
  const services = source.publisher;
  const {contentRoot,viewRoot} = mount(ctx,source);
  const intent = () => ctx.retention.get(resource);
  const assertCurrent = () => {
    for (const row of rows) {
      const state = ctx.retention.get(key(row));
      if (state?.revision!==row.intentRevision || state.desiredPresence!=="evicted" || journal.selection(row.item))
        throw Error("Selection changed");
    }
    if (ctx.retention.removals.read(id,schema,key)?.finishedAt!==null) throw Error("Removal completed");
    return current(ctx,source,plan,contentRoot,true);
  };
  const ids = rows.map(r=>r.item);
  let witness:Awaited<ReturnType<typeof seedWitness>>|undefined;
  return {
    reservation, intent, intentRevision:plan.intentRevision, resource,
    siblings:rows.slice(1).map(row=>({resource:key(row),intentRevision:row.intentRevision})),
    demandChanged:()=>rows.some(row=>ctx.retention.get(key(row))?.desiredPresence==="present"),
    mount:()=>mount(ctx,source), directory:".podible-retention", checkpoint:"item-retention",
    observeDisk:adapters.observeDisk, reclaimableAllocation:adapters.reclaimableAllocation, afterCheckpoint:adapters.afterCheckpoint,
    assertCurrent, removalFence:effect=>ctx.retention.removalFence(assertCurrent,()=>{ witness?.verify(); effect(); }),
    async retireView(fence,active) {
      if ("views" in plan) return withPublicationLock(viewRoot,async()=>retireLinks(plan,contentRoot,viewRoot,fence));
      // The managed recording is exposed directly by the selection which
      // reserveRemoval already detached. There is no external view to retract.
      if (source.recording) return;
      if (!services) throw Error("Publisher unavailable");
      const submitted = await services.submitted(plan.version,ids);
      active();
      if (submitted.length) await services.retract(plan.version,ids);
      if ((await services.submitted(plan.version,ids)).length) throw Error("Publication still submitted");
    },
    safety:!services && !source.recording ? {kind:"exclusive"} : {
      kind:"independent",scope:"set",
      async inventory(){ assertCurrent(); },
      async seeds(objects) {
        const holding = assertCurrent();
        if (!holding) throw Error("Missing inventory");
        const proofs=new Map(objects.map(f=>[f.id,f.sha256!]));
        const fresh = services ? await seedWitness(services,holding,plan.files,proofs)
          : await managedSeedWitness(contentRoot,adapters.seedObservation,holding,plan.files,proofs);
        if (witness && fresh.obligations.some((o,i)=>o.id!==witness!.obligations[i]?.id))
          throw Error("Seed registration changed during removal");
        witness = fresh;
        return {state:"verified-independent-seed-store"};
      },
      async playback(){ return services ? !(await services.submitted(plan.version,ids)).length : !ids.some(item=>journal.selection(item)); },
    },
    restore(present) {
      if (services) for (const file of plan.files)
        if (present.includes(file.id)) refreshFinalization(contentRoot,plan.contentId,file);
      let restored = true;
      for (const row of rows) {
        const paths = plan.files.filter(f=>row.ids.includes(f.id) && present.includes(f.id)).map(f=>path.join(contentRoot,f.relativePath));
        const state = ctx.retention.get(key(row))!;
        const selected = state.desiredPresence==="present" && paths.length===row.ids.length &&
          journal.restore(row.item,plan.version,row.publisher,paths);
        restored &&= selected;
        ctx.retention.observe(key(row),{expectedRevision:state.revision,
          actualPresence:selected?"present":"unknown",reason:"New request during cleanup"});
      }
      return {restored};
    },
    selectedEntries:()=>source.recording ? [] : ctx.bookEntries(viewRoot),
    reconcilePublisher:services ? async()=>{
      const selected = ids.filter(item=>journal.selection(item)?.version===plan.version);
      if (!selected.length) return;
      const coverage = ctx.versionFiles(plan.version,selected);
      const submitted = await services.submitted(plan.version,selected);
      const missing = coverage.filter(row=>!submitted.includes(row.itemId));
      if (missing.length) await services.publish(plan.version,missing);
      const visible = await services.verify(plan.version,coverage);
      if (visible==="pending" || visible.length!==selected.length || selected.some(id=>!visible.includes(id)))
        throw Error("Restored publication not visible");
    }:undefined,
  };
}

export function holdings(ctx:Context,source:HoldingEvidence,adapters:RetentionAdapters):PressureSource {
  const { retention: { journal } } = ctx;
  const {family,publisher:services} = source;
  return {
    async observe() {
      try { return await (adapters.observeDisk ?? observeRetentionDisk)(mount(ctx,source).contentRoot); }
      catch { return null; }
    },
    async audit(device) {
      const location = mount(ctx,source), {contentRoot,viewRoot,contentId} = location;
      const page = source.page();
      if (!page) return [];
      let views:ReturnType<typeof bookViewEntries>|undefined;
      return auditPressurePage(page.entries,()=>ctx.active(),async entry=>{
        const {version} = entry;
        const book = "book" in entry ? entry : undefined;
        if (book && (journal.bookBusy(book.book) || ctx.testingBook(book.book))) return;
        const holding = ctx.retention.holding(family,version,book);
        if (!holding) return;
        const {created,claims} = holding, snapshot = fingerprint(holding);
        const inventory = [...new Map(holding.rows.map(row=>[row.id,row])).values()];
        const items = [...new Set(holding.rows.map(row=>row.item))];
        if (!inventory.length || inventory.length>20) return;
        const now = adapters.now?.() ?? Date.now();
        const usage = holdingUsage(created,claims,items.map(item=>({item,...ctx.usage(item,version)})),now);
        if (!usage) return;
        // A shared version is one candidate only while every member still
        // selects it. A restored request can reuse the original claim date.
        const selections = items.map(item=>({
          item, selected:journal.selection(item), intent:ctx.retention.get(key({item})),
        }));
        if (selections.some(({selected,intent})=>selected?.version!==version ||
            (intent && (intent.desiredPresence!=="present" || !pastRequestGrace([intent.updatedAt],now))))) return;
        const observed:ObservedFile[] = [];
        for (const member of inventory) {
          const relativePath = path.relative(contentRoot,member.path);
          if (path.join(contentRoot,relativePath)!==member.path || (book && !adoptedFilePath.test(relativePath))) return;
          const file:ObservedFile = {id:book ? randomUUID() : member.id,relativePath,...unknownAllocation,
            presence:"present",ownership:"verified-owned",references:"verified-unshared"};
          const object = await observeObject(contentRoot,file,member.size);
          if (!object || object.linkCount!==1 || object.device!==device) return;
          file.verifiedReclaimableBytes = await verifiedAllocation(object,adapters.reclaimableAllocation);
          if (!file.verifiedReclaimableBytes) return;
          observed.push(file);
        }
        const files = await freezeRemoval(contentRoot,observed,device);
        const rows = selections.map(({item,selected,intent},index)=>({
          item,publisher:selected!.publisher,latest:usage.history[index]!.lastViewedAt!,
          intentRevision:(intent?.revision ?? 0)+1,
          ids:book ? files.map(f=>f.id) : holding.rows.filter(r=>r.item===item).map(r=>r.id),
        }));
        const {item,intentRevision} = rows[0]!;
        const base = {id:randomUUID(),createdAt:new Date().toISOString(),item,intentRevision,device,contentId,files,version};
        let plan:Plan, witness:Awaited<ReturnType<typeof seedWitness>>|undefined;
        if (book) {
          if (!files.every(file=>owned(contentRoot,file))) return;
          views ??= ctx.bookEntries(viewRoot);
          const selected = views.filter(entry=>inventory.some(m=>m.path===entry.contentPath));
          if (selected.length!==files.length || observeRecoveryView(location,selected).state!=="present") return;
          plan = schema.parse({...base,reason:"Free disk space after book use",book:book.book,
            publisher:book.publisher,latest:usage.lastDownload,
            views:selected.map(e=>({relativePath:e.relativePath,contentRelativePath:path.relative(contentRoot,e.contentPath)}))});
        } else if (services || source.recording) {
          const proofs = new Map<string,string>();
          for (const file of files) {
            if (services) {
              const finalized = await finalizedCanonicalObject(contentRoot,path.join(contentRoot,file.relativePath));
              if (finalized?.id!==file.id) return;
            }
            proofs.set(file.id,await originalProof(contentRoot,file,retentionDigest));
          }
          try {
            if (services) {
              const visible = await services.verify(version,ctx.versionFiles(version,items));
              if (visible==="pending" || visible.length!==items.length || items.some(id=>!visible.includes(id))) return;
              witness = await seedWitness(services,holding,files,proofs);
            } else {
              const publisher=rows[0]!.publisher;
              if (!publisher || items.length!==1) return;
              await source.recording!.verify(ctx.libraryRoot(),version,item,publisher,holding.rows);
              witness = await managedSeedWitness(contentRoot,adapters.seedObservation,holding,files,proofs);
            }
          } catch { return; }
          plan = schema.parse({...base,reason:"Free disk space after use",family,members:rows,fingerprint:snapshot});
        } else return;
        const resource = key(plan);
        const {audit} = assessRemoval(observed,{
          resource:{desiredPresence:ctx.retention.get(resource)?.desiredPresence ?? "present",actualPresence:"present"},
          watchState:"watched", seeding:witness ? {kind:"obligations",obligations:witness.obligations} : {kind:"verified-not-applicable"},
          claims:{activeAcquisitions:0,publishing:false,libraryWriter:false},
        }, {...usage,now});
        if (!audit.eligible) return;
        return {key:item,eligible:true,requests:usage.requests,items,history:usage.history,
          reclaimableBytes:audit.reclaimableBytes,
          async commit(guard) {
            if (!await guard(device)) return;
            ctx.reserveHolding(plan,rows.map(row=>({...row,version})),()=>{
              ctx.active();
              if (mount(ctx,source).contentId!==contentId) throw Error("Mount changed");
              current(ctx,source,plan,contentRoot,false,snapshot);
              witness?.verify();
              for (const file of files) {
                const name = path.join(contentRoot,file.relativePath);
                if (realpathSync(name)!==name || !matchesRetentionFile(lstatSync(name,{bigint:true}),file))
                  throw Error("Retention object changed before reservation");
              }
            });
          },
        };
      },page.advance);
    },
  };
}
