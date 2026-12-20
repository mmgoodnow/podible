import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { withdrawalPlan } from "@podible/engine/demand";
import { AttemptStore } from "./attempts";
import { claimHistory } from "./claims";
import { assertNoRetirement } from "./retirement";

export type Item = { id: string; format: string; policyKey: string };
export type ClaimInput = {
  id: string;
  userId: number | null;
  source: string;
  workId: string;
  family: string;
  items: readonly Item[];
};
type Submission = (ClaimInput & { mode:"new" | "renew" | "extend" })
  | (Omit<ClaimInput,"id"> & { mode:"exact"; source:"direct"; userId:number });

/** Commands compose with their caller's transaction. Extending membership is
 * intentionally different from asking for something again after withdrawal. */
export class DemandStore {
  constructor(private readonly db: Database) {}

  removeWork(work: string, requestIds: readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Demand removal requires a transaction");
    const selected = sql<string>`(SELECT value FROM json_each(${JSON.stringify(requestIds)}))`;
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_request_items as m")
      .innerJoin("lifecycle_items as i", "i.id", "m.item_id").select("m.id")
      .where("m.id", "in", selected).where("i.work_id", "!=", work).limit(1)))
      throw new Error("Cannot remove a request shared with another work");
    typedRun(this.db, dbSql.deleteFrom("lifecycle_requests").where("id", "in", selected));
    typedRun(this.db, dbSql.deleteFrom("lifecycle_events").where("item_id", "in",
      dbSql.selectFrom("lifecycle_items").select("id").where("work_id", "=", work)));
    typedRun(this.db, dbSql.deleteFrom("lifecycle_items").where("work_id", "=", work));
    typedRun(this.db, dbSql.deleteFrom("lifecycle_works").where("id", "=", work));
  }

  // An extension adds membership without renewing every other item in
  // the request. New claims and renewals update the request itself.
  latestRequestAt(itemIds: readonly string[]): string | null {
    if (!itemIds.length) return null;
    const result = typedGet(this.db, sql<{ at: string }>`
      WITH items AS (SELECT value FROM json_each(${JSON.stringify(itemIds)})), dates(at) AS (
        SELECT created_at FROM lifecycle_demands WHERE item_id IN items AND withdrawn_at IS NULL
        UNION ALL
        SELECT e.occurred_at FROM lifecycle_events e
        JOIN lifecycle_demands d ON d.id=e.reference AND d.item_id=e.item_id
        WHERE e.item_id IN items AND e.event='extended' AND d.withdrawn_at IS NULL
      )
      SELECT at FROM dates ORDER BY julianday(at) IS NULL DESC, julianday(at) DESC LIMIT 1
    `);
    if (result && !Number.isFinite(Date.parse(result.at))) throw new Error("Unknown request date");
    return result?.at ?? null;
  }

  private event(item: string, event: string, id: string, at: string) {
    typedRun(this.db, dbSql.insertInto("lifecycle_events").values({ item_id: item, event, reference: id, occurred_at: at }));
  }

  // A pack may contain additional items. Identity alone creates no demand.
  identify(workId: string, item: Item) {
    if (!this.db.inTransaction) throw new Error("Item writes require a transaction");
    typedRun(this.db, dbSql.insertInto("lifecycle_items")
      .values({ id: item.id, work_id: workId, format: item.format, policy_key: item.policyKey })
      .onConflict(oc => oc.column("id").doNothing()));
    this.requireIdentity(workId,item);
  }

  private requireIdentity(workId:string, item:Item) {
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_items").select("id").where("id", "=", item.id)
      .where("work_id", "=", workId).where("format", "=", item.format).where("policy_key", "=", item.policyKey)))
      throw new Error("Item identity conflict");
  }

  owned(requestId: string, userId: number) {
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_requests as r")
      .innerJoin("lifecycle_request_items as m", "m.id", "r.id").innerJoin("lifecycle_items as i", "i.id", "m.item_id")
      .select(["i.work_id as workId", "i.id"]).where("r.id", "=", requestId).where("r.user_id", "=", userId)
      .where("r.withdrawn_at", "is", null).orderBy("i.id"));
    const workId = rows[0]?.workId;
    if (!workId || rows.some(row => row.workId !== workId)) throw new Error("Active request not found");
    return { workId, itemIds: rows.map(row => row.id) };
  }

  request(input: ClaimInput, at: string, mode: "new" | "renew" | "extend" = "new") {
    this.submit({...input,mode},at);
  }

  private exactRequest(userId:number, itemIds:string[]) {
    const items = JSON.stringify(itemIds);
    return typedGet(this.db, sql<{ id: string }>`
      SELECT d.id FROM lifecycle_demands d WHERE d.user_id=${userId} AND d.withdrawn_at IS NULL AND d.source='direct'
      GROUP BY d.id HAVING count(*)=json_array_length(${items})
        AND count(*)=sum(d.item_id IN (SELECT value FROM json_each(${items}))) LIMIT 1`)?.id;
  }

  // Resolve identity under the same writer lock as membership. Catalog
  // projection and job admission keep their enclosing transaction open.
  submit(submission: Submission, at: string) {
    const itemIds = submission.items.map(item => item.id);
    if (!itemIds.length || new Set(itemIds).size !== itemIds.length)
      throw new Error("Incomplete or ambiguous item coverage");
    return this.db.transaction(() => {
      const { mode } = submission;
      // Only an exact active retry is a no-op. Never renew a withdrawn UUID.
      if (mode === "exact") {
        const requestId = this.exactRequest(submission.userId,itemIds);
        if (requestId) {
          if (!typedGet(this.db, dbSql.selectFrom("lifecycle_works").select("id")
            .where("id", "=", submission.workId).where("family", "=", submission.family)))
            throw new Error("Conflicting work identity");
          for (const item of submission.items) this.requireIdentity(submission.workId,item);
          return {requestId,itemIds};
        }
      }
      const input = mode === "exact" ? {...submission,id:crypto.randomUUID()} : submission;
      assertNoRetirement(this.db,itemIds);
      const prior = typedGet(this.db, dbSql.selectFrom("lifecycle_requests")
        .select(["user_id", "withdrawn_at"]).where("id", "=", input.id));
      if (prior && (mode === "new" || mode === "exact" || prior.user_id !== input.userId)) throw new Error("Request ID already used");
      if (!prior && mode === "extend") throw new Error("Unknown request");
      const renewing = prior && prior.withdrawn_at !== null && mode === "renew";
      if (!prior) {
        typedRun(this.db, dbSql.insertInto("lifecycle_requests")
          .values({ id: input.id, user_id: input.userId, source: input.source, created_at: at }));
      } else if (renewing) {
        // Renewal reopens all prior membership, not only the new selection.
        const priorItems = typedAll(this.db, dbSql.selectFrom("lifecycle_request_items")
          .select("item_id").where("id", "=", input.id));
        assertNoRetirement(this.db,priorItems.map(row => row.item_id));
        typedRun(this.db, dbSql.updateTable("lifecycle_requests")
          .set({ withdrawn_at: null, created_at: at }).where("id", "=", input.id));
        typedRun(this.db, dbSql.insertInto("lifecycle_events").columns(["item_id", "event", "reference", "occurred_at"])
          .expression(eb => eb.selectFrom("lifecycle_request_items")
            .select(["item_id", eb.val("requested").as("event"), "id as reference", eb.val(at).as("occurred_at")])
            .where("id", "=", input.id)));
      }
      typedRun(this.db, dbSql.insertInto("lifecycle_works").values({ id: input.workId, family: input.family })
        .onConflict(oc => oc.column("id").doNothing()));
      if (!typedGet(this.db, dbSql.selectFrom("lifecycle_works").select("id")
        .where("id", "=", input.workId).where("family", "=", input.family)))
        throw new Error("Work identity conflict");
      if (prior && mode === "renew" && input.source === "direct")
        typedRun(this.db, dbSql.updateTable("lifecycle_requests").set({ source: "direct", created_at: at })
          .where("id", "=", input.id).where("source", "=", "adopted"));
      if (prior && typedGet(this.db, dbSql.selectFrom("lifecycle_request_items as m")
        .innerJoin("lifecycle_items as i", "i.id", "m.item_id").select("m.id")
        .where("m.id", "=", input.id).where("i.work_id", "!=", input.workId).limit(1)))
        throw new Error("Request work changed");
      for (const item of input.items) {
        this.identify(input.workId,item);
        const inserted = typedRun(this.db, dbSql.insertInto("lifecycle_request_items")
          .values({ id: input.id, item_id: item.id }).onConflict(oc => oc.doNothing()));
        if (!inserted.changes) continue;
        this.event(item.id,mode === "extend" ? "extended" : "requested",input.id,at);
      }
      if (mode === "exact") {
        const owned = this.owned(input.id,submission.userId);
        if (owned.workId !== input.workId) throw Error("Conflicting work identity");
        const members = new Set(owned.itemIds);
        if (members.size !== itemIds.length || itemIds.some(id => !members.has(id)))
          throw Error("Conflicting request membership");
      }
      return {requestId:input.id,itemIds};
    }).immediate();
  }

  withdraw(id: string, userId: number | null, at: string) {
    return this.db.transaction(() => {
      const changed = typedRun(this.db, dbSql.updateTable("lifecycle_requests").set({ withdrawn_at: at })
        .where("id", "=", id).where("user_id", "is", userId).where("withdrawn_at", "is", null));
      if (!changed.changes) return null;
      const items = typedAll(this.db, dbSql.selectFrom("lifecycle_request_items").select("item_id").where("id", "=", id));
      for (const { item_id } of items) this.event(item_id,"withdrawn",id,at);
      if (!items.length) throw new Error("Missing withdrawal membership");
      return withdrawalPlan(claimHistory(this.db,items.map(row => row.item_id)),
        new AttemptStore(this.db).affectedBy(id));
    }).immediate();
  }
}
