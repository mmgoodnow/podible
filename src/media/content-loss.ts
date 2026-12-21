import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { fileManifest, publicationFileUse, VersionStore } from "@podible/lifecycle/store";
import { lostFileDownloads } from "../db/lifecycle/origins";
import { assertPublicationLinks } from "../db/lifecycle/publication-reads";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { videoMembers } from "../db/lifecycle/video-members";
import { z } from "zod";
import type { JobRow } from "../app-types";
import type { RecoveryKey, RecoveryTarget } from "./recovery-types";
import { RetentionRepo } from "./retention-repo";

type Member = {
  item:string; work:string; family:string; format:string; policy:string; version:string|null;
  pending:number; busy:number; suspended:number; intact:number; episode:number|null; air:string|null;
};
type Claim = {item:string; id:string; user:number|null; created:string};
export type LossInventory = ReturnType<ContentLossRepo["inventory"]>;

export class ContentLossRepo {
  constructor(private db: Database, private beforeWrite: () => void,
    private getJob: (id: number) => Pick<JobRow, "status"> | null) {}

  inventory(key:RecoveryTarget) {
    // A registered request may cover several items sharing the same object.
    // A format-specific request must never authorize discovery of a sibling format.
    const scope = key.namespace==="tv-target" ? sql`SELECT item_id FROM lifecycle_tv_items WHERE target_id=${key.id}`
      : key.namespace==="movie-target" ? sql`SELECT 'movie:' || ${key.id}`
      : sql`SELECT ${key.id} UNION ALL SELECT sibling.item_id FROM lifecycle_publications p
          JOIN lifecycle_publications sibling USING(version_id,status)
          JOIN lifecycle_items i ON i.id=p.item_id JOIN lifecycle_works w ON w.id=i.work_id
          WHERE p.item_id=${key.id} AND p.status='active' AND w.family='books'
          UNION ALL SELECT item_id FROM lifecycle_request_items WHERE id=(
          SELECT d.id FROM lifecycle_demands d JOIN lifecycle_items i ON i.id=d.item_id
          JOIN lifecycle_works w ON w.id=i.work_id
          WHERE d.item_id=${key.id} AND d.withdrawn_at IS NULL AND w.family<>'books' ORDER BY d.id LIMIT 1)`;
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
    if (key.namespace==="item" && members.some(m=>m.family==="movies" || m.family==="tv"))
      throw Error("Catalog selection requires its revisioned target");
    const ids = JSON.stringify(members.map(m=>m.item));
    const claims = typedAll(this.db, sql<Claim>`
      SELECT item_id item,id,user_id user,created_at created FROM lifecycle_demands
      WHERE item_id IN (SELECT value FROM json_each(${ids})) AND withdrawn_at IS NULL ORDER BY id,item_id LIMIT 501`);
    const files = typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_version_files as m", j => j.onRef("m.item_id", "=", "p.item_id").onRef("m.version_id", "=", "p.version_id"))
      .innerJoin("lifecycle_files as f", "f.id", "m.file_id")
      .select(["p.item_id as item", "p.version_id as version", "f.id", "f.path", "f.size_bytes as sizeBytes"])
      .where("p.item_id", "in", sql<string>`(SELECT value FROM json_each(${ids}))`)
      .where("p.status", "=", "active").orderBy("p.item_id").orderBy("m.sequence").orderBy("f.id").limit(501));
    if ([members,claims,files].some(rows=>rows.length>500) ||
        members.some(m=>m.version!==null && (!m.intact || !files.some(f=>f.item===m.item))))
      throw Error("Incomplete or oversized selection");
    return {members,claims,files};
  }

  plan(key:RecoveryTarget, inventory:LossInventory, missing:string[]) {
    const {members,claims,files} = inventory;
    const lost = missing.map(id=>key.namespace==="item" ? id : "managed:"+id);
    const affected = files.filter(f=>lost.includes(f.id));
    const selections = [...new Map(affected.map(({item,version})=>[item,{item,version}])).values()];
    if (lost.length && publicationFileUse(this.db,lost,selections)!=="exclusive")
      throw Error("Lost file is unselected or shared; joint invalidation is required");
    if (members.some(m=>m.pending || m.busy)) throw Error("Acquisition or publication in progress");
    const needed = members.filter(m=>(!m.version || selections.some(s=>s.item===m.item)) && !m.suspended &&
      claims.some(c=>c.item===m.item) && (m.episode===null || (m.air && Date.parse(m.air)<=Date.now())));
    // One object can cover withdrawn and still-wanted items. Invalidate its
    // whole selection, but authorize each lost object by a live claim on it.
    if (lost.some(id=>!affected.some(f=>f.id===id && needed.some(m=>m.item===f.item))))
      throw Error("Lost file lacks active demand");
    return {lost,selections,needed};
  }

  invalidate(key: RecoveryTarget, expectedRevision: number|null, fileIds: string[], operationId: string) {
    z.string().uuid().parse(operationId);
    z.array(z.string().min(1)).min(1).max(20).parse(fileIds);
    if (new Set(fileIds).size !== fileIds.length) throw Error("Duplicate lost file");
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const inventory = this.inventory(key);
      const {lost,selections} = this.plan(key,inventory,fileIds);
      const store = new VersionStore(this.db);
      const now = new Date().toISOString();
      if (key.namespace!=="item") {
        const id = Number(key.id), prefix = key.namespace==="movie-target" ? "movie" : "tv";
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
        const retention = new RetentionRepo(this.db,this.beforeWrite), intent = retention.get(key);
        if (intent?.desiredPresence!=="present") throw Error("Loss recovery requires retained present intent");
        for (const file of fileIds) typedRun(this.db, dbSql.insertInto("media_content_losses").values({
          file_id: z.string().uuid().parse(file), namespace: key.namespace, target_id: id, operation_id: operationId, observed_at: now,
        }));
        const remaining = inventory.members.some(m=>m.version && !selections.some(s=>s.item===m.item));
        retention.observe(key,{expectedRevision:intent.revision,actualPresence:remaining ? "unknown" : "missing",
          reason:"Confirmed canonical loss; original demand retained and only affected selections invalidated"});
      }
      store.invalidate(selections,lost,now);
    });
  }

  /** Retry successful source releases whose adopted copy was lost, not previously rejected releases. */
  fileIds(key: RecoveryKey): string[] {
    return typedAll(this.db, dbSql.selectFrom("media_content_losses").select("file_id").where("namespace", "=", key.namespace).where("target_id", "=", Number(key.id)).orderBy("file_id").limit(501)).map(row => row.file_id);
  }

  retryDownloads(key: RecoveryKey): { offer_key: string; native_id: string }[] {
    if (key.namespace !== "movie-target" && key.namespace !== "tv-target") return [];
    return lostFileDownloads(this.db,key.namespace,Number(key.id));
  }
}

export function assertVersionContentAvailable(db: Database, kind: "movie" | "tv", versionId: number) {
  if (typedGet(db, sql`SELECT 1 FROM ${sql.raw(videoMembers(db,kind))} f JOIN media_content_losses l ON l.file_id=f.file_id WHERE f.version_id=${versionId} LIMIT 1`))
    throw new Error("Version contains confirmed missing content; reacquire into new canonical identities");
}
