import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { DemandStore, LifecycleStore } from "@podible/lifecycle/store";
import { inventory, persistedScope } from "./admission-scope";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import type { LibraryStore } from "../library-store";
import { OperationStore } from "../operations";
import { reuseWork } from "./acquisition-schedule";
import type { RequestRestoration } from "../retention-relations";
import type { FileRecord, ItemScope, Work } from "@podible/engine/item";
import { familyById, familyByStorage } from "@podible/application/formats";
import type { ItemCommand } from "@podible/application/item-command";

type Jobs = Pick<LibraryStore,"transaction" | "withdrawWork" | "admit" | "familyIdentities">;

/** Job identity and request membership are committed with the lifecycle
 * command. A caller cannot supply a user, file, transfer or attempt ID. */
export class ItemJobs {
  readonly store: LifecycleStore;
  constructor(private db: Database, private jobs: Jobs, guard: () => void,
    private retention: RequestRestoration, readonly retirement: RetirementStore) {
    this.store = new LifecycleStore(db, undefined, guard);
  }

  family(workId: string) {
    const work = typedGet(this.db, dbSql.selectFrom("lifecycle_works").select("family").where("id", "=", workId));
    if (!work) throw new Error("Unknown work");
    return work.family;
  }

  private admission(workId:string) {
    const registration = familyByStorage(this.family(workId),this.jobs.familyIdentities);
    if (registration.adapter!=="ordered") throw Error("Mismatched admission command");
    return {kind:"items",family:registration.family} as const;
  }

  owned(requestId: string, userId: number) {
    return new DemandStore(this.db).owned(requestId,userId);
  }

  request(userId: number, family: string, work: Work) {
    return this.jobs.transaction(() => {
      const registration = familyById(family,this.jobs.familyIdentities);
      if (registration.adapter!=="ordered") throw Error("Mismatched admission command");
      if (work.items.some(item=>!registration.formats.includes(item.format))) throw Error("Unregistered item format");
      const { requestId,itemIds } = new DemandStore(this.db).submit({
        ...work, family:registration.storageFamily, userId, source:"direct", mode:"exact",
      },new Date().toISOString());
      this.retention.restoreRequestedItems(itemIds);
      const acquisitionId = this.jobs.admit({...this.admission(work.workId),requestId,userId,reason:"initial"}).primary?.acquisition.id ?? null;
      return { requestId,acquisitionId };
    });
  }

  change(requestId: string, userId: number, action: "upgrade"): {requestId:string;acquisitionId:string|null};
  change(requestId: string, userId: number, action: "withdraw"): {requestId:string;jobId:number|null};
  change(requestId: string, userId: number, action: "upgrade" | "withdraw") {
    return this.jobs.transaction(() => {
      const { workId } = this.owned(requestId,userId);
      const admission = this.admission(workId);
      if (action !== "withdraw") {
        const acquisitionId = this.jobs.admit({...admission,requestId,userId,reason:action}).primary?.acquisition.id ?? null;
        return { requestId,acquisitionId };
      }
      const plan = this.store.withdraw(requestId,userId);
      // A reuse already in flight may need to settle a client add. Wake
      // its exact operation so the executor rechecks the withdrawn grant.
      const operations = new OperationStore(this.db, () => {});
      for (const {operation_id} of typedAll(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("operation_id")
        .where("outcome_kind", "is", null).where(sql<boolean>`value_json->>'$.command.grant.requestId'=${requestId}`))) {
        const op = operations.get("reuse:"+operation_id);
        if (!op || !reuseWork.accepts(op)) throw Error("Missing reuse operation");
        if (!operations.wake(op.id) && !operations.retryFailed(op.kind,op.id))
          throw Error("Cannot settle reuse operation");
      }
      const jobId = this.jobs.withdrawWork(plan,{});
      return { requestId,jobId };
    });
  }

  versionFiles(versionId: string, items: readonly string[]) {
    const files = inventory(this.db,items,versionId);
    return items.map(itemId => ({itemId,files:files.get(itemId)!}));
  }

  registrationFiles(transferId: string) {
    return typedAll(this.db, sql<FileRecord>`
      SELECT f.id,f.path,f.size_bytes AS sizeBytes FROM lifecycle_transfer_files x
      JOIN lifecycle_files f ON f.id=x.file_id WHERE x.transfer_id=${transferId}`);
  }

  scope({ id, workId, action }: ItemCommand, phase: "acquire" | "reconcile" | "settle-add" = "acquire",
    position?:(itemId:string)=>number): ItemScope {
    const settling = phase === "settle-add";
    if (action === "retire") throw Error("Missing or mismatched acquisition coverage");
    const scope = this.db.transaction(() => persistedScope(this.db,id,{workId,reason:action,settling}))();
    if (phase === "acquire" && !scope.items.some(item => item.wanted)) throw new Error("Item demand changed");
    return this.ordered(scope,position);
  }

  seedScope(requestId:string,userId:number,position?: (id:string)=>number) {
    const {workId,itemIds} = this.owned(requestId,userId);
    const files = this.store.reuseFiles(itemIds);
    const items = typedAll(this.db, sql<{id:string;format:string;policyKey:string;active:string}>`
      SELECT i.id,i.format,i.policy_key policyKey,p.version_id active FROM lifecycle_items i
      JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      WHERE i.id IN (SELECT value FROM json_each(${JSON.stringify(itemIds)})) AND NOT EXISTS
        (SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id) ORDER BY i.id`);
    if (items.length!==itemIds.length || new Set(items.map(item=>item.active)).size!==1)
      throw Error("Missing active files or origins");
    return this.ordered({workId,action:"reuse",items:items.map(item=>({...item,wanted:true,files:files.get(item.id)!}))},position);
  }

  private ordered({workId,action,items:members}:ItemScope,position?:(id:string)=>number):ItemScope {
    if (position) {
      const ordered = members.map(item=>({item,index:position(item.id)}));
      if (ordered.some(row=>!Number.isSafeInteger(row.index) || row.index<0) ||
          new Set(ordered.map(row=>row.index)).size!==ordered.length)
        throw new Error("Invalid catalog order");
      return {workId,action,items:ordered.sort((a,b)=>a.index-b.index).map(row=>row.item)};
    }
    return { workId,action,items: members };
  }
}
