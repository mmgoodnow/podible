import { assertActive, type Lease, type Repository, type Settings } from "../runtime/capabilities";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { z } from "zod";
import {createHash} from "node:crypto";
import {familyFor,type ItemServices} from "./item-family";
import {finalizedCanonicalObject} from "./canonical-download";
import {seedWitness} from "./pressure-seeds";
import {originalProof,refreshFinalization} from "./eviction-files";
import {retentionDigest} from "./retention-filesystem";
import { auditProposal, auditPressurePage, holdingUsage, type PressureSource } from "@podible/engine/retention";
import { bookContentRoot, bookViewEntries, ownedBookPath, verifyBookRecord } from "../library/book-storage";
import { observeRecoveryView, recoveryDirectory, recoveryJson, type RecoveryMount } from "./recovery-filesystem";
import { ext4ReclaimableAllocation, inspectRetentionFile, observeRetentionDisk } from "./retention-filesystem";
import { physicalRemovalFile } from "./retention-policy-types";
import type { RetentionAdapters } from "./retention-policy";
import { type EvictionPolicy, retireLinks } from "./eviction";
import { withPublicationLock } from "./publication";

const edition = z.object({
  id:z.string().uuid(), createdAt:z.string().datetime(), intentRevision:z.number().int().positive(),
  reason:z.literal("Free disk space after book use"),
  item:z.string().regex(/^(audio|ebook):[1-9]\d*$/), version:z.string().regex(/^book:[1-9]\d*$/),
  book:z.number().int().positive(), publisher:z.string().nullable(), latest:z.string().datetime(),
  contentId:z.string().uuid(), device:z.string().regex(/^\d+$/),
  files:z.array(physicalRemovalFile.refine(f=>ownedBookPath.test(f.relativePath))).min(1).max(20),
  views:z.array(z.object({relativePath:z.string(),contentRelativePath:z.string()})).min(1).max(20),
}).strict();
const member = z.object({item:z.string().min(1),publisher:z.string().nullable(),latest:z.string().datetime(),
  intentRevision:z.number().int().positive(),ids:z.array(z.string().uuid()).min(1)});
const schema = z.union([edition,edition.pick({id:true,createdAt:true,intentRevision:true,contentId:true,device:true}).extend({
  reason:z.literal("Free disk space after use"),family:z.string().min(1),version:z.string().min(1),item:z.string().min(1),
  fingerprint:z.string(),members:z.array(member).min(1),files:z.array(physicalRemovalFile).min(1).max(20),
}).strict()]);
type Plan = z.infer<typeof schema>;
type Context = Repository & Settings<"libraryRoot"> & {itemServices?:ItemServices};
const key = ({item}:Pick<Plan,"item">) => ({namespace:"item",id:item});
function members(plan:Plan) {
  return "members" in plan ? plan.members : [{...plan,ids:plan.files.map(f=>f.id)}];
}
function registered(ctx:Context,family:string) {
  const services = ctx.itemServices;
  if (!services) throw Error("Missing item storage");
  familyFor(services.families,family);
  return services;
}
function mount(ctx:Context,family?:string):RecoveryMount {
  const contentRoot = family ? registered(ctx,family).storage.contentRoot : bookContentRoot(ctx.getSettings().libraryRoot);
  const viewRoot = family ? contentRoot : path.dirname(path.dirname(contentRoot));
  if (!recoveryDirectory(contentRoot)) throw Error("Missing storage");
  const contentId = z.object({id:z.string().uuid()}).parse(recoveryJson(path.join(contentRoot,".podible-content.json"))).id;
  if (!family && z.object({contentId:z.string()}).parse(recoveryJson(path.join(viewRoot,".podible-view.json"))).contentId!==contentId)
    throw Error("Book mount changed");
  return {root:viewRoot,viewRoot,contentRoot,contentId,state:"verified",reason:"Verified storage",evidence:contentId};
}

function owned(root:string,file:Plan["files"][number]) {
  const source = path.join(root,file.relativePath);
  return recoveryDirectory(path.dirname(source)) && verifyBookRecord(source,file,
    recoveryJson(path.join(path.dirname(source),".podible-file.json")));
}

function fingerprint(value:unknown) {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

function current(ctx:Context,plan:Plan,root:string) {
  const {repo} = ctx, journal = repo.retention.journal;
  for (const row of members(plan))
    if (repo.itemJobs.store.usage(row.item,plan.version).latest!==row.latest) throw Error("Usage changed");
  if ("family" in plan) {
    const holding = repo.retention.holding(plan.family,plan.version);
    if (!holding || fingerprint(holding)!==plan.fingerprint ||
        plan.members[0]?.item!==plan.item || plan.members[0].intentRevision!==plan.intentRevision ||
        plan.members.length!==new Set(holding.rows.map(r=>r.item)).size ||
        plan.files.length!==new Set(holding.rows.map(r=>r.id)).size ||
        holding.rows.some(row=>!plan.members.some(m=>m.item===row.item && m.ids.includes(row.id)) ||
          !plan.files.some(f=>f.id===row.id && path.join(root,f.relativePath)===row.path &&
            f.sizeBytes===row.size && f.device===plan.device))) throw Error("Removal inventory changed");
    return holding;
  }
  const files = journal.exclusiveFiles(plan.item,plan.version);
  if (!plan.item.endsWith(":"+plan.book) || repo.testRequests.get("book",plan.book) || journal.bookBusy(plan.book) ||
      files.length!==plan.files.length || files.some((entry,index)=>{
        const file = plan.files[index]!;
        return file.device!==plan.device || entry.path!==path.join(root,file.relativePath) ||
          entry.size!==file.sizeBytes || !owned(root,file);
      })) throw new Error("Book removal evidence changed");
}

export function holdingPolicy(ctx:Context,id:string,adapters:RetentionAdapters):EvictionPolicy {
  const {repo} = ctx, journal = repo.retention.journal;
  const reservation = repo.retention.removals.read(id,schema,key);
  if (!reservation) throw Error("Missing removal");
  const {plan} = reservation, resource = key(plan), rows = members(plan);
  const family = "family" in plan ? plan.family : undefined;
  const services = family && registered(ctx,family);
  const {contentRoot,viewRoot} = mount(ctx,family);
  const intent = () => repo.retention.get(resource);
  const assertCurrent = () => {
    for (const row of rows) {
      const state = repo.retention.get(key(row));
      if (state?.revision!==row.intentRevision || state.desiredPresence!=="evicted" || journal.selection(row.item))
        throw Error("Selection changed");
    }
    if (repo.retention.removals.read(id,schema,key)?.finishedAt!==null) throw Error("Removal completed");
    return current(ctx,plan,contentRoot);
  };
  const ids = rows.map(r=>r.item);
  let witness:(()=>void)|undefined;
  return {
    reservation, intent, intentRevision:plan.intentRevision, resource,
    siblings:rows.slice(1).map(row=>({resource:key(row),intentRevision:row.intentRevision})),
    demandChanged:()=>rows.some(row=>repo.retention.get(key(row))?.desiredPresence==="present"),
    mount:()=>mount(ctx,family), directory:".podible-retention", checkpoint:"item-retention",
    observeDisk:adapters.observeDisk, reclaimableAllocation:adapters.reclaimableAllocation, afterCheckpoint:adapters.afterCheckpoint,
    assertCurrent, removalFence:effect=>repo.retention.removalFence(assertCurrent,()=>{ witness?.(); effect(); }),
    async retireView(fence,active) {
      if ("views" in plan) return withPublicationLock(viewRoot,async()=>retireLinks(plan,contentRoot,viewRoot,fence));
      if (!services) throw Error("Publisher unavailable");
      const submitted = await services.submitted(plan.version,ids);
      active();
      if (submitted.length) await services.retract(plan.version,ids);
      if ((await services.submitted(plan.version,ids)).length) throw Error("Publication still submitted");
    },
    safety:!services ? {kind:"exclusive"} : {
      kind:"independent",scope:"set",
      async inventory(){ assertCurrent(); },
      async seeds(objects) {
        const holding = assertCurrent();
        if (!holding) throw Error("Missing inventory");
        witness = await seedWitness(services,holding,plan.files,new Map(objects.map(f=>[f.id,f.sha256!])));
        witness();
        return {state:"verified-independent-seed-store"};
      },
      async playback(){ return !(await services.submitted(plan.version,ids)).length; },
    },
    restore(present) {
      if (services) for (const file of plan.files)
        if (present.includes(file.id)) refreshFinalization(contentRoot,plan.contentId,file);
      let restored = true;
      for (const row of rows) {
        const paths = plan.files.filter(f=>row.ids.includes(f.id) && present.includes(f.id)).map(f=>path.join(contentRoot,f.relativePath));
        const state = repo.retention.get(key(row))!;
        const selected = state.desiredPresence==="present" && paths.length===row.ids.length &&
          journal.restore(row.item,plan.version,row.publisher,paths);
        restored &&= selected;
        repo.retention.observe(key(row),{expectedRevision:state.revision,
          actualPresence:selected?"present":"unknown",reason:"New request during cleanup"});
      }
      return {restored};
    },
    selectedEntries:()=>bookViewEntries(repo,viewRoot),
    reconcilePublisher:services ? async()=>{
      const selected = ids.filter(item=>journal.selection(item)?.version===plan.version);
      if (!selected.length) return;
      const coverage = repo.itemJobs.versionFiles(plan.version,selected);
      const submitted = await services.submitted(plan.version,selected);
      const missing = coverage.filter(row=>!submitted.includes(row.itemId));
      if (missing.length) await services.publish(plan.version,missing);
      const visible = await services.verify(plan.version,coverage);
      if (visible==="pending" || visible.length!==selected.length || selected.some(id=>!visible.includes(id)))
        throw Error("Restored publication not visible");
    }:undefined,
  };
}

export function holdings(ctx:Context & Lease,job:number,adapters:RetentionAdapters):PressureSource[] {
  const {repo} = ctx, journal = repo.retention.journal;
  return [undefined,...ctx.itemServices?.families.map(f=>f.family) ?? []].map((family):PressureSource=>{
    const cursor = family ? "pressure-family:"+family : "book-pressure-cursor";
    const page = () => family ? repo.retention.publishedVersions(family,repo.getJsonState<string>(cursor) ?? "")
      : journal.editions(repo.getJsonState<number>(cursor) ?? 0);
    return {
      async observe() {
        if (!page().length && !repo.getJsonState(cursor)) return null;
        try { return await (adapters.observeDisk ?? observeRetentionDisk)(mount(ctx,family).contentRoot); }
        catch { return null; }
      },
      async audit(device) {
        const location = mount(ctx,family), {contentRoot,viewRoot,contentId} = location;
        const entries = page();
        const last = entries.at(-1);
        let views:ReturnType<typeof bookViewEntries>|undefined;
        return auditPressurePage<{version:string}|ReturnType<typeof journal.editions>[number]>(entries,()=>assertActive(ctx),async entry=>{
          const {version} = entry;
          const book = "book" in entry ? entry : undefined;
          if (book && (journal.bookBusy(book.book) || repo.testRequests.get("book",book.book))) return;
          const holding = family ? repo.retention.holding(family,version) : undefined;
          if (!book && !holding) return;
          const created = book ? book.created : holding!.created;
          const claims = book ? repo.catalog.claims({id:book.book,addedAt:created}) : holding!.claims;
          const inventory = book ? journal.exclusiveFiles(book.item,version) :
            [...new Map(holding!.rows.map(row=>[row.id,row])).values()];
          const items = book ? [book.item] : [...new Set(holding!.rows.map(row=>row.item))];
          if (!inventory.length || inventory.length>20) return;
          const now = adapters.now?.() ?? Date.now();
          const usage = holdingUsage(created,claims,items.map(item=>({item,...repo.itemJobs.store.usage(item,version)})),now);
          if (!usage) return;
          const files:Plan["files"] = [];
          const proofs = new Map<string,string>();
          for (const member of inventory) {
            const relativePath = path.relative(contentRoot,member.path);
            if (book && !ownedBookPath.test(relativePath)) return;
            const found = await inspectRetentionFile(contentRoot,{relativePath});
            if (!found || found.stat.nlink!==1n || String(found.stat.dev)!==device || Number(found.stat.size)!==member.size) return;
            const {stat} = found;
            const file = {id:book?randomUUID():member.id,relativePath,device,inode:String(stat.ino),sizeBytes:member.size,
              allocatedBytes:Number(stat.blocks*512n),mtimeNs:String(stat.mtimeNs),ctimeNs:String(stat.ctimeNs)};
            const bytes = await (adapters.reclaimableAllocation ?? ext4ReclaimableAllocation)({
              ...file,canonicalPath:found.path,linkCount:1,
            });
            if (!bytes || bytes>file.allocatedBytes) return;
            const physical = {...file,reclaimableBytes:bytes};
            if (book) {
              if (!owned(contentRoot,physical)) return;
            } else {
              const finalized = await finalizedCanonicalObject(contentRoot,member.path);
              if (finalized?.id!==member.id) return;
              proofs.set(file.id,await originalProof(contentRoot,physical,retentionDigest));
            }
            files.push(physical);
          }
          const rows = items.map((item,index)=>({
            item,publisher:journal.selection(item)?.publisher ?? null,latest:usage.history[index]!.lastViewedAt!,
            intentRevision:(repo.retention.get({namespace:"item",id:item})?.revision ?? 0)+1,
            ids:holding ? holding.rows.filter(r=>r.item===item).map(r=>r.id) : files.map(f=>f.id),
          }));
          const {item,intentRevision} = rows[0]!;
          const base = {id:randomUUID(),createdAt:new Date().toISOString(),item,intentRevision,device,contentId,files,version};
          let plan:Plan, witness:(()=>void)|undefined;
          if (book) {
            views ??= bookViewEntries(repo,viewRoot);
            const selected = views.filter(entry=>inventory.some(m=>m.path===entry.contentPath));
            if (selected.length!==files.length || observeRecoveryView(location,selected).state!=="present") return;
            plan = schema.parse({...base,reason:"Free disk space after book use",book:book.book,
              publisher:book.publisher,latest:usage.lastDownload,
              views:selected.map(e=>({relativePath:e.relativePath,contentRelativePath:path.relative(contentRoot,e.contentPath)}))});
          } else if (family && holding) {
            const services = registered(ctx,family);
            try {
              const visible = await services.verify(version,repo.itemJobs.versionFiles(version,items));
              if (visible==="pending" || visible.length!==items.length || items.some(id=>!visible.includes(id))) return;
              witness = await seedWitness(services,holding,files,proofs);
              witness();
            } catch { return; }
            plan = schema.parse({...base,reason:"Free disk space after use",family,members:rows,fingerprint:fingerprint(holding)});
          } else return;
          const resource = key(plan);
          const audit = auditProposal({
            resource:{desiredPresence:repo.retention.get(resource)?.desiredPresence ?? "present",actualPresence:"present"},
            watchState:"watched", seeding:holding ? {kind:"obligations",obligations:files.map(f=>({
              id:f.id,remainingSeedableCopies:1,verifiedSecondsSeeded:null,requiredSecondsSeeded:null,otherRequirements:"unknown",
            }))} : {kind:"verified-not-applicable"},
            claims:{activeAcquisitions:0,publishing:false,libraryWriter:false},
            files:files.map(file=>({fileId:file.device+":"+file.inode,ownership:"verified-owned",
              references:"verified-unshared",verifiedReclaimableBytes:file.reclaimableBytes})),
          }, {...usage,now});
          if (!audit.eligible) return;
          return {key:item,eligible:true,requests:usage.requests,items,history:usage.history,
            reclaimableBytes:audit.reclaimableBytes,
            async commit(guard) {
              if (!await guard(device)) return;
              repo.retention.reserveRemoval(plan,resource,intentRevision-1,()=>job,()=>{
                assertActive(ctx);
                if (mount(ctx,family).contentId!==contentId) throw Error("Mount changed");
                current(ctx,plan,contentRoot);
                witness?.();
                for (const row of rows) {
                  const active = journal.selection(row.item);
                  if (active?.version!==version || active.publisher!==row.publisher) throw Error("Selection changed");
                  if (row.item!==item) repo.retention.evict(key(row),{expectedRevision:row.intentRevision-1,reason:plan.reason});
                  journal.withdraw(row.item,version);
                }
              });
            },
          };
        },()=>repo.setJsonState(cursor,entries.length===20 && last ? ("id" in last ? last.id : last.version) : family?"":0));
      },
    };
  });
}
