import { publicationDecision } from "@podible/lifecycle/engine-decision";
import type { ViewObservation, Event } from "@podible/engine/values/engine";
import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { fileManifest, publicationFileUse, VersionStore } from "@podible/lifecycle/store";
import { assertPublicationLinks } from "../db/lifecycle/publication-reads";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { z } from "zod";
import type { JobRow } from "../app-types";
import { familyByStorage, type FamilyIdentity } from "@podible/application/formats";
import { managedId } from "./storage-paths";
import { recoveryPolicies, type LossInventory, type Member } from "./recovery-policy";
import type { RecoveryKey, RecoveryTarget } from "./recovery-types";
import { RetentionRepo } from "./retention-repo";

export type { LossInventory } from "./recovery-policy";

// Resolve the wire address to selections, never to every item in a request.
// A co-owner in another version is deliberately outside this scope: the
// global publicationFileUse proof will require joint invalidation instead.
const selectionScope = {
  "tv-target": (id:string) => sql`SELECT item_id FROM lifecycle_tv_items WHERE target_id=${id}`,
  "movie-target": (id:string) => sql`SELECT 'movie:' || ${id}`,
  item: (id:string) => sql`SELECT ${id} UNION ALL
    SELECT sibling.item_id FROM lifecycle_publications p
    JOIN lifecycle_version_files f USING(item_id,version_id)
    JOIN lifecycle_version_files sibling USING(version_id,file_id)
    JOIN lifecycle_publications s ON s.item_id=sibling.item_id AND s.version_id=sibling.version_id
    WHERE p.item_id=${id} AND p.status='active' AND s.status='active'`,
};

export class ContentLossRepo {
  constructor(private db: Database, private beforeWrite: () => void,
    private getJob: (id: number) => Pick<JobRow, "status"> | null) {}

  inventory(key:RecoveryTarget, registrations?:readonly FamilyIdentity[]):LossInventory {
    const scope = selectionScope[key.namespace](key.id);
    const members = typedAll(this.db, sql<Member>`
      SELECT i.id item,i.work_id work,w.family,i.format,i.policy_key policy,p.version_id version,
        EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id) suspended,
        EXISTS(SELECT 1 FROM lifecycle_publications WHERE item_id=i.id AND status='staged') pending,
        EXISTS(SELECT 1 FROM lifecycle_acquisition_items m JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
          WHERE m.item_id=i.id AND m.reserved=1 AND a.status='open') busy,
        v.file_manifest=${sql.raw(fileManifest)} intact,t.episode_id episode,e.metadata_json ->> '$.airDate' air
      FROM lifecycle_items i JOIN lifecycle_works w ON w.id=i.work_id
      LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      LEFT JOIN lifecycle_versions v ON v.id=p.version_id
      LEFT JOIN lifecycle_tv_items t ON t.item_id=i.id LEFT JOIN tv_episodes e ON e.id=t.episode_id
      WHERE i.id IN (${scope}) ORDER BY i.id LIMIT 501`);
    const first = members[0];
    if (!first) throw Error("Missing recovery membership");
    const {adapter, family, formats} = familyByStorage(first.family, registrations);
    const policy = recoveryPolicies[adapter];
    if (key.namespace !== (policy.projection?.namespace ?? "item") ||
        members.some(m => m.family !== first.family || m.work !== first.work ||
          !formats.some(format => format === m.format) || !policy.matches(key,m)))
      throw Error("Mismatched recovery membership");
    const ids = JSON.stringify(members.map(m=>m.item));
    const claims = typedAll(this.db, sql<LossInventory["claims"][number]>`
      SELECT item_id item,id,user_id user,created_at created FROM lifecycle_demands
      WHERE item_id IN (SELECT value FROM json_each(${ids})) AND withdrawn_at IS NULL ORDER BY id,item_id LIMIT 501`);
    const files = typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_version_files as m", j => j.onRef("m.item_id", "=", "p.item_id").onRef("m.version_id", "=", "p.version_id"))
      .innerJoin("lifecycle_files as f", "f.id", "m.file_id")
      .select(["p.item_id as item", "p.version_id as version", "f.id", "f.path", "f.size_bytes as sizeBytes"])
      .where("p.item_id", "in", sql<string>`(SELECT value FROM json_each(${ids}))`)
      .$if(key.namespace==="item", q => q.where(eb => eb("f.id", "in",
        eb.selectFrom("lifecycle_version_files as own").select("own.file_id")
          .where("own.item_id", "=", key.id).whereRef("own.version_id", "=", "p.version_id"))))
      .where("p.status", "=", "active").orderBy("p.item_id").orderBy("m.sequence").orderBy("f.id").limit(501));
    if ([members,claims,files].some(rows=>rows.length>500) ||
        members.some(m=>m.version!==null && (!m.intact || !files.some(f=>f.item===m.item))))
      throw Error("Incomplete or oversized selection");
    return {adapter,family,members,claims,files};
  }

  plan(inventory:LossInventory, missing:string[], view?:ViewObservation) {
    const {members,claims,files} = inventory;
    const policy = recoveryPolicies[inventory.adapter];
    const lost = missing.map(policy.inventoryId);
    const event = {
      kind:"view-observed" as const,
      ...view ?? {target:members[0]!.work,revision:"revalidate",mount:"verified" as const,
        view:"not-selected" as const,content:"missing" as const,wanted:true,blocked:false},
      blocked:!!view?.blocked || members.some(m=>!!m.pending || !!m.busy),
      coverage:{ missing:lost,members:members.map(m=>({
        item:m.item,version:m.version,files:files.filter(f=>f.item===m.item).map(f=>f.id),
        wanted:!m.suspended && claims.some(c=>c.item===m.item),eligible:policy.eligible(m),
      })) },
    };
    const {recovery,action} = publicationDecision(event);
    const selections = recovery?.selections ?? [];
    if (lost.length && publicationFileUse(this.db,lost,[...selections])!=="exclusive")
      throw Error("Lost file is unselected or shared; joint invalidation is required");
    if (action==="blocked" || lost.length && !recovery) throw Error("Unverified or unwanted content loss");
    const needed = members.filter(m=>recovery?.items.includes(m.item));
    return {lost,selections:[...selections],needed,event,action};
  }

  authorize(event:Extract<Event,{kind:"view-observed"}>, id:string, repair:()=>void) {
    return publicationDecision(event,{db:this.db,id,repair}).action;
  }

  invalidate(key: RecoveryTarget, expectedRevision: number|null, fileIds: string[], operationId: string,
    registrations?: readonly FamilyIdentity[]) {
    z.string().uuid().parse(operationId);
    z.array(z.string().min(1)).min(1).max(20).parse(fileIds);
    if (new Set(fileIds).size !== fileIds.length) throw Error("Duplicate lost file");
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const inventory = this.inventory(key, registrations);
      const {lost,selections} = this.plan(inventory,fileIds);
      const store = new VersionStore(this.db);
      const now = new Date().toISOString();
      const projection = recoveryPolicies[inventory.adapter].projection;
      if (projection) {
        const target = {namespace:projection.namespace, id:key.id};
        const id = Number(key.id), prefix = projection.kind;
        if (selections.some(s=>!s.version.startsWith(prefix+":"))) throw Error("Foreign selection requires joint invalidation");
        assertPublicationLinks(this.db,prefix,id);
        // A discovery writer can predate its first item reservation.
        const attempts = typedAll(this.db, sql<{job_id:number|null;finished_at:string|null}>`SELECT job_id,finished_at FROM ${sql.raw(videoHistory(this.db,prefix).attempts)} WHERE target_id=${id} LIMIT 101`);
        if (attempts.length>100 || attempts.some(a=>{
          const job = a.job_id && this.getJob(a.job_id);
          return job ? ["queued","running"].includes(job.status) : !a.finished_at;
        })) throw Error("Acquisition ownership unresolved");
        const scope = prefix+":"+key.id;
        if (expectedRevision===null || typedGet(this.db, dbSql.selectFrom("lifecycle_publication_intents").select("scope").where("scope", "=", scope)) ||
            !store.advance(scope,expectedRevision).changes) throw Error("Selection changed");
        const retention = new RetentionRepo(this.db,this.beforeWrite), intent = retention.get(target);
        if (intent?.desiredPresence!=="present") throw Error("Loss recovery requires retained present intent");
        for (const file of fileIds) typedRun(this.db, dbSql.insertInto("media_content_losses").values({
          file_id: managedId.parse(file), namespace: target.namespace, target_id: id, operation_id: operationId, observed_at: now,
        }));
        const remaining = inventory.members.some(m=>m.version && !selections.some(s=>s.item===m.item));
        retention.observe(target,{expectedRevision:intent.revision,actualPresence:remaining ? "unknown" : "missing",
          reason:"Confirmed canonical loss; original demand retained and only affected selections invalidated"});
      }
      store.invalidate(selections,lost,now);
    });
  }

  /** Confirmed losses remain unavailable for eviction even if a path is reused. */
  fileIds(key: RecoveryKey): string[] {
    return typedAll(this.db, dbSql.selectFrom("media_content_losses").select("file_id").where("namespace", "=", key.namespace).where("target_id", "=", Number(key.id)).orderBy("file_id").limit(501)).map(row => row.file_id);
  }
}
