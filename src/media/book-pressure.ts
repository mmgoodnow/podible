import { randomUUID } from "node:crypto";
import path from "node:path";
import { z } from "zod";
import { requesterCount } from "@podible/engine/demand";
import { pastRequestGrace, type PressureSource } from "@podible/engine/retention";
import { bookContentRoot, bookViewEntries, ownedBookPath, verifyBookRecord } from "../library/book-storage";
import { assertWorkerActive, type WorkerContext } from "../worker/context";
import { observeRecoveryView, recoveryDirectory, recoveryJson, type RecoveryMount } from "./recovery-filesystem";
import { ext4ReclaimableAllocation, inspectRetentionFile, observeRetentionDisk } from "./retention-filesystem";
import { physicalRemovalFile } from "./retention-policy-types";
import type { RetentionAdapters } from "./retention-policy";
import { executeFileEviction, retireLinks } from "./eviction";
import { withPublicationLock } from "./publication";

const schema = z.object({
  id:z.string().uuid(), createdAt:z.string().datetime(), revision:z.number().int().positive(),
  item:z.string().regex(/^(audio|ebook):[1-9]\d*$/), version:z.string().regex(/^book:[1-9]\d*$/),
  book:z.number().int().positive(), publisher:z.string().nullable(), latest:z.string().datetime(),
  contentId:z.string().uuid(), device:z.string().regex(/^\d+$/),
  files:z.array(physicalRemovalFile.refine(f=>ownedBookPath.test(f.relativePath))).min(1).max(20),
  views:z.array(z.object({relativePath:z.string(),contentRelativePath:z.string()})).min(1).max(20),
}).strict();
type Plan = z.infer<typeof schema>;
const key = ({item}:Pick<Plan,"item">) => ({namespace:"item",id:item});

function mount(ctx:WorkerContext):RecoveryMount {
  const contentRoot = bookContentRoot(ctx.getSettings().libraryRoot);
  const viewRoot = path.dirname(path.dirname(contentRoot));
  if (!recoveryDirectory(contentRoot)) throw new Error("Missing book storage");
  const contentId = z.object({id:z.string().uuid()}).parse(recoveryJson(path.join(contentRoot,".podible-content.json"))).id;
  if (z.object({contentId:z.string()}).parse(recoveryJson(path.join(viewRoot,".podible-view.json"))).contentId!==contentId)
    throw new Error("Book mount changed");
  return {root:viewRoot,viewRoot,contentRoot,contentId,state:"verified",reason:"Matching book storage and view",evidence:contentId};
}

function owned(root:string,file:Plan["files"][number]) {
  const source = path.join(root,file.relativePath);
  return recoveryDirectory(path.dirname(source)) && verifyBookRecord(source,file,
    recoveryJson(path.join(path.dirname(source),".podible-file.json")));
}

function current(ctx:WorkerContext,plan:Plan,root:string) {
  const {repo} = ctx, journal = repo.retention.journal;
  const files = journal.exclusiveFiles(plan.item,plan.version);
  if (!plan.item.endsWith(":"+plan.book) || repo.testRequests.get("book",plan.book) || journal.bookBusy(plan.book) ||
      repo.itemJobs.store.usage(plan.item,plan.version).latest!==plan.latest ||
      files.length!==plan.files.length || files.some((entry,index)=>{
        const file = plan.files[index]!;
        return file.device!==plan.device || entry.path!==path.join(root,file.relativePath) ||
          entry.size!==file.sizeBytes || !owned(root,file);
      })) throw new Error("Book removal evidence changed");
}

export async function executeBookRemoval(ctx:WorkerContext,id:string,adapters:RetentionAdapters) {
  const {repo} = ctx, journal = repo.retention.journal;
  const reservation = repo.retention.removals.read(id,schema,key);
  if (!reservation) throw new Error("Missing book removal");
  const {plan} = reservation, resource = key(plan);
  const {contentRoot,viewRoot} = mount(ctx);
  const intent = () => repo.retention.get(resource);
  const assertCurrent = () => {
    const state = intent();
    if (state?.revision!==plan.revision || state.desiredPresence!=="evicted" || journal.selection(plan.item) ||
        repo.retention.removals.read(id,schema,key)?.finishedAt!==null) throw new Error("Book selection changed");
    current(ctx,plan,contentRoot);
  };
  await executeFileEviction(ctx,reservation,{
    mount:()=>mount(ctx), directory:".podible-retention", checkpoint:"item-retention",
    observeDisk:adapters.observeDisk, reclaimableAllocation:adapters.reclaimableAllocation, afterCheckpoint:adapters.afterCheckpoint,
    assertCurrent, removalFence:effect=>repo.transaction(()=>{ assertCurrent(); effect(); }),
    supersedingRevision() {
      const state = intent();
      return state?.desiredPresence==="present" && state.revision>plan.revision ? state.revision : null;
    },
    retireView:fence=>withPublicationLock(viewRoot,async()=>retireLinks(plan,contentRoot,viewRoot,fence)),
    async revalidate() { assertCurrent(); },
    finish(absent,receipt) {
      repo.retention.observe(resource,{expectedRevision:plan.revision,actualPresence:"missing",reason:"Released book files"});
      repo.retention.removals.finish(id,{...receipt,absent});
    },
    supersede({present,absent}) {
      const restored = !absent.length && present.length===plan.files.length && !journal.selection(plan.item);
      repo.retention.removals.finish(id,{outcome:"superseded",present,absent,restored});
      if (restored) journal.select(plan.item,plan.version,plan.publisher);
      repo.retention.observe(resource,{expectedRevision:intent()!.revision,
        actualPresence:restored?"present":"unknown",reason:"New book request during cleanup"});
    },
    restoredIds:result=>z.object({present:z.array(z.string().uuid())}).parse(result).present,
    selectedEntries:()=>bookViewEntries(repo,viewRoot),
  });
}

export function books(ctx:WorkerContext,job:number,adapters:RetentionAdapters):PressureSource {
  const {repo} = ctx, journal = repo.retention.journal;
  return {
    async observe() {
      if (!journal.editions().length) return null;
      try { return await (adapters.observeDisk ?? observeRetentionDisk)(mount(ctx).contentRoot); }
      catch { return null; }
    },
    async audit(device) {
      const location = mount(ctx), {contentRoot,viewRoot,contentId} = location;
      const cursor = "book-pressure-cursor";
      const page = journal.editions(repo.getJsonState<number>(cursor) ?? 0);
      const options:Awaited<ReturnType<PressureSource["audit"]>> = [];
      let entries:ReturnType<typeof bookViewEntries>|undefined;
      for (const edition of page) {
        const {book,item,version,publisher,created} = edition;
        const usage = repo.itemJobs.store.usage(item,version);
        if (!usage.latest || journal.bookBusy(book) || repo.testRequests.get("book",book)) continue;
        const claims = repo.catalog.claims({id:book,addedAt:created});
        if (!pastRequestGrace([created,usage.latest,...claims.map(c=>c.createdAt)],adapters.now?.() ?? Date.now())) continue;
        const members = journal.exclusiveFiles(item,version);
        if (!members.length || members.length>20) continue;
        const resource = key(edition), revision = repo.retention.get(resource)?.revision ?? 0;
        const files:Plan["files"] = [];
        for (const member of members) {
          const relativePath = path.relative(contentRoot,member.path);
          if (!ownedBookPath.test(relativePath)) break;
          const found = await inspectRetentionFile(contentRoot,{relativePath});
          if (!found || found.stat.nlink!==1n || String(found.stat.dev)!==device || Number(found.stat.size)!==member.size) break;
          const {stat} = found;
          const file = {id:randomUUID(),relativePath,device,inode:String(stat.ino),sizeBytes:member.size,
            allocatedBytes:Number(stat.blocks*512n),mtimeNs:String(stat.mtimeNs),ctimeNs:String(stat.ctimeNs)};
          const bytes = await (adapters.reclaimableAllocation ?? ext4ReclaimableAllocation)({
            ...file,canonicalPath:found.path,linkCount:1,
          });
          if (!bytes || bytes>file.allocatedBytes || !owned(contentRoot,{...file,reclaimableBytes:bytes})) break;
          files.push({...file,reclaimableBytes:bytes});
        }
        if (files.length!==members.length) continue;
        entries ??= bookViewEntries(repo,viewRoot);
        const selected = entries.filter(entry=>members.some(m=>m.path===entry.contentPath));
        if (selected.length!==files.length || observeRecoveryView(location,selected).state!=="present") continue;
        const views = selected.map(e=>({relativePath:e.relativePath,contentRelativePath:path.relative(contentRoot,e.contentPath)}));
        const plan = schema.parse({id:randomUUID(),createdAt:new Date().toISOString(),revision:revision+1,
          book,item,version,publisher,latest:usage.latest,device,contentId,files,views});
        options.push({key:item,eligible:true,requests:requesterCount(claims),
          reclaimableBytes:files.reduce((n,file)=>n+file.reclaimableBytes,0),
          history:[{playCount:usage.days,lastViewedAt:usage.latest}],
          async commit(guard) {
            if (!await guard(device)) return;
            repo.transaction(()=>{
              assertWorkerActive(ctx);
              const active = journal.selection(item);
              if (active?.version!==version || active.publisher!==publisher || mount(ctx).contentId!==contentId)
                throw new Error("Book selection changed");
              current(ctx,plan,contentRoot);
              repo.retention.evict(resource,{expectedRevision:revision,reason:"Free disk space after book use"});
              journal.select(item,null);
              repo.retention.removals.reserve(resource,plan,job);
            });
            await adapters.afterCheckpoint?.("intent-committed");
            await executeBookRemoval(ctx,plan.id,adapters);
          },
        });
      }
      repo.setJsonState(cursor,page.length<20?0:page.at(-1)!.id);
      return options;
    },
  };
}
