import type { Database } from "bun:sqlite";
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
    const selected = JSON.stringify(requestIds);
    if (this.db.query(`SELECT 1 FROM lifecycle_request_items m JOIN lifecycle_items i ON i.id=m.item_id
      WHERE m.id IN (SELECT value FROM json_each(?)) AND i.work_id<>? LIMIT 1`).get(selected,work))
      throw new Error("Cannot remove a request shared with another work");
    this.db.run("DELETE FROM lifecycle_requests WHERE id IN (SELECT value FROM json_each(?))",[selected]);
    this.db.run("DELETE FROM lifecycle_events WHERE item_id IN (SELECT id FROM lifecycle_items WHERE work_id=?)",[work]);
    this.db.run("DELETE FROM lifecycle_items WHERE work_id=?",[work]);
    this.db.run("DELETE FROM lifecycle_works WHERE id=?",[work]);
  }

  // An extension adds membership without renewing every other item in
  // the request. New claims and renewals update the request itself.
  latestRequestAt(itemIds: readonly string[]): string | null {
    if (!itemIds.length) return null;
    const result = this.db.query<{ at: string }, [string]>(`
      WITH items AS (SELECT value FROM json_each(?)), dates(at) AS (
        SELECT created_at FROM lifecycle_demands WHERE item_id IN items AND withdrawn_at IS NULL
        UNION ALL
        SELECT e.occurred_at FROM lifecycle_events e
        JOIN lifecycle_demands d ON d.id=e.reference AND d.item_id=e.item_id
        WHERE e.item_id IN items AND e.event='extended' AND d.withdrawn_at IS NULL
      )
      SELECT at FROM dates ORDER BY julianday(at) IS NULL DESC, julianday(at) DESC LIMIT 1
    `).get(JSON.stringify(itemIds));
    if (result && !Number.isFinite(Date.parse(result.at))) throw new Error("Unknown request date");
    return result?.at ?? null;
  }

  private event(item: string, event: string, id: string, at: string) {
    this.db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)", [item,event,id,at]);
  }

  // A pack may contain additional items. Identity alone creates no demand.
  identify(workId: string, item: Item) {
    if (!this.db.inTransaction) throw new Error("Item writes require a transaction");
    this.db.run("INSERT INTO lifecycle_items(id,work_id,format,policy_key) VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",
      [item.id,workId,item.format,item.policyKey]);
    this.requireIdentity(workId,item);
  }

  private requireIdentity(workId:string, item:Item) {
    if (!this.db.query("SELECT 1 FROM lifecycle_items WHERE id=? AND work_id=? AND format=? AND policy_key=?")
      .get(item.id,workId,item.format,item.policyKey)) throw new Error("Item identity conflict");
  }

  owned(requestId: string, userId: number) {
    const rows = this.db.query<{ workId: string; id: string },[string,number]>(`
      SELECT i.work_id AS workId,i.id FROM lifecycle_demands d JOIN lifecycle_items i ON d.item_id=i.id
      WHERE d.id=? AND d.user_id=? AND d.withdrawn_at IS NULL ORDER BY i.id`).all(requestId,userId);
    const workId = rows[0]?.workId;
    if (!workId || rows.some(row => row.workId !== workId)) throw new Error("Active request not found");
    return { workId, itemIds: rows.map(row => row.id) };
  }

  request(input: ClaimInput, at: string, mode: "new" | "renew" | "extend" = "new") {
    this.submit({...input,mode},at);
  }

  private exactRequest(userId:number, itemIds:string[]) {
    return this.db.query<{ id: string },[number,string]>(`
      SELECT d.id FROM lifecycle_demands d WHERE d.user_id=? AND d.withdrawn_at IS NULL AND d.source='direct'
      GROUP BY d.id HAVING count(*)=json_array_length(?2)
        AND count(*)=sum(d.item_id IN (SELECT value FROM json_each(?2))) LIMIT 1`).get(userId,JSON.stringify(itemIds))?.id;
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
          if (!this.db.query("SELECT 1 FROM lifecycle_works WHERE id=? AND family=?").get(submission.workId,submission.family))
            throw new Error("Conflicting work identity");
          for (const item of submission.items) this.requireIdentity(submission.workId,item);
          return {requestId,itemIds};
        }
      }
      const input = mode === "exact" ? {...submission,id:crypto.randomUUID()} : submission;
      assertNoRetirement(this.db,itemIds);
      const prior = this.db.query<{ user_id: number | null; withdrawn_at: string | null },[string]>(
        "SELECT user_id,withdrawn_at FROM lifecycle_requests WHERE id=?").get(input.id);
      if (prior && (mode === "new" || mode === "exact" || prior.user_id !== input.userId)) throw new Error("Request ID already used");
      if (!prior && mode === "extend") throw new Error("Unknown request");
      const renewing = prior && prior.withdrawn_at !== null && mode === "renew";
      if (!prior) {
        this.db.run("INSERT INTO lifecycle_requests(id,user_id,source,created_at) VALUES(?,?,?,?)",
          [input.id,input.userId,input.source,at]);
      } else if (renewing) {
        // Renewal reopens all prior membership, not only the new selection.
        const priorItems = this.db.query<{item_id:string},[string]>(
          "SELECT item_id FROM lifecycle_request_items WHERE id=?").all(input.id);
        assertNoRetirement(this.db,priorItems.map(row => row.item_id));
        this.db.run("UPDATE lifecycle_requests SET withdrawn_at=NULL,created_at=? WHERE id=?", [at,input.id]);
        this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
          SELECT item_id,'requested',id,? FROM lifecycle_request_items WHERE id=?`, [at,input.id]);
      }
      this.db.run("INSERT INTO lifecycle_works(id,family) VALUES(?,?) ON CONFLICT(id) DO NOTHING", [input.workId,input.family]);
      if (!this.db.query("SELECT 1 FROM lifecycle_works WHERE id=? AND family=?").get(input.workId,input.family))
        throw new Error("Work identity conflict");
      if (prior && mode === "renew" && input.source === "direct")
        this.db.run("UPDATE lifecycle_requests SET source='direct',created_at=? WHERE id=? AND source='adopted'",[at,input.id]);
      if (prior && this.db.query(`SELECT 1 FROM lifecycle_request_items m JOIN lifecycle_items i ON i.id=m.item_id
        WHERE m.id=? AND i.work_id<>? LIMIT 1`).get(input.id,input.workId)) throw new Error("Request work changed");
      for (const item of input.items) {
        this.identify(input.workId,item);
        const inserted = this.db.run("INSERT INTO lifecycle_request_items VALUES(?,?) ON CONFLICT DO NOTHING", [input.id,item.id]);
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
      const changed = this.db.run("UPDATE lifecycle_requests SET withdrawn_at=? WHERE id=? AND user_id IS ? AND withdrawn_at IS NULL",
        [at,id,userId]);
      if (!changed.changes) return null;
      const items = this.db.query<{ item_id: string },[string]>("SELECT item_id FROM lifecycle_request_items WHERE id=?").all(id);
      for (const { item_id } of items) this.event(item_id,"withdrawn",id,at);
      if (!items.length) throw new Error("Missing withdrawal membership");
      return withdrawalPlan(claimHistory(this.db,items.map(row => row.item_id)),
        new AttemptStore(this.db).affectedBy(id));
    }).immediate();
  }
}
