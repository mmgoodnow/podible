import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun } from "@podible/database";
import { z } from "zod";

export const recoveriesSchema = `
CREATE TABLE IF NOT EXISTS lifecycle_recovery_operations (
  sequence INTEGER PRIMARY KEY,
  operation_id TEXT NOT NULL UNIQUE,
  descriptor TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS lifecycle_recovery_targets (
  operation_id TEXT NOT NULL REFERENCES lifecycle_recovery_operations(operation_id),
  namespace TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  revision TEXT NOT NULL,
  position INTEGER,
  action TEXT CHECK(action IN ('repair-view','queue-acquisition')),
  receipt_json TEXT CHECK(json_valid(receipt_json) OR receipt_json IS NULL),
  PRIMARY KEY(operation_id,namespace,resource_id),
  UNIQUE(operation_id,position),
  CHECK((position IS NULL) = (action IS NULL)),
  CHECK(position IS NOT NULL OR receipt_json IS NOT NULL)
) STRICT;`;

const operationLimit = 256;
const digest = z.string().regex(/^[a-f0-9]{64}$/);
const key = z.strictObject({ namespace: z.string().min(1), id: z.string().min(1) });
const target = z.strictObject({ key, expectedRevision: digest, action: z.enum(["repair-view", "queue-acquisition"]) });
const targets = z.array(target).min(1).max(20);
const outcome = z.strictObject({
  status: z.enum(["queued", "repaired", "unchanged"]),
  jobIds: z.array(z.number().int().positive().safe()),
  reasons: z.array(z.strictObject({ code: z.string(), message: z.string() })),
});
const receipt = outcome.extend({ key, revision: digest });
type Target = z.infer<typeof target>;
type Receipt = z.infer<typeof receipt>;
type Row = Pick<import("@podible/database/schema").DB["lifecycle_recovery_targets"],
  "namespace" | "resource_id" | "revision" | "receipt_json">;
const descriptor = (batch: Target[]) => new Bun.CryptoHasher("sha256").update(JSON.stringify(batch)).digest("hex");

function readReceipt(row: Row) {
  return row.receipt_json === null ? null : {
    key: {namespace:row.namespace, id:row.resource_id}, revision:row.revision,
    ...outcome.parse(JSON.parse(row.receipt_json)),
  };
}

export class RecoveryStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}

  operation(requested?: string) {
    const operationId = requested ?? typedGet(this.db, dbSql.selectFrom("lifecycle_recovery_operations")
      .select("operation_id").orderBy("sequence", "desc").limit(1))?.operation_id ?? null;
    const binding = operationId && typedGet(this.db, dbSql.selectFrom("lifecycle_recovery_operations")
      .select("descriptor").where("operation_id", "=", operationId));
    if (!operationId || !binding) return {status:"not-found", operationId} as const;
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_recovery_targets").selectAll()
      .where("operation_id", "=", operationId).orderBy("position"));
    if (!rows.some(row => row.action !== null)) return {status:"legacy", operationId} as const;
    const batch = targets.parse(rows.map(row => ({
      key:{namespace:row.namespace,id:row.resource_id}, expectedRevision:row.revision, action:row.action,
    })));
    if (descriptor(batch) !== binding.descriptor) throw new Error("Recovery command does not match its stored binding");
    return {status:"recorded", command:{operationId, targets:batch}, receipts:rows.flatMap(row => readReceipt(row) ?? [])} as const;
  }

  bind(command: {operationId:string; targets:Target[]}) {
    if (!this.db.inTransaction) throw new Error("Recovery binding requires a transaction");
    this.beforeWrite();
    const id = z.string().uuid().parse(command.operationId), batch = targets.parse(command.targets);
    const hash = descriptor(batch);
    const prior = this.operation(id);
    if (prior.status === "recorded") return descriptor(prior.command.targets) === hash;
    if (prior.status === "legacy") {
      if (!typedGet(this.db, dbSql.selectFrom("lifecycle_recovery_operations").select("operation_id")
        .where("operation_id", "=", id).where("descriptor", "=", hash)))
        return false;
    } else {
      if (typedGet(this.db, dbSql.selectFrom("lifecycle_recovery_operations").select("operation_id")
        .limit(1).offset(operationLimit - 1))) return "limit" as const;
      typedRun(this.db, dbSql.insertInto("lifecycle_recovery_operations").values({ operation_id: id, descriptor: hash }));
    }
    // Digest-only commands may already have receipts. Attach them only at the original revision.
    batch.forEach(({key,expectedRevision,action},position) => {
      if (!typedRun(this.db, dbSql.insertInto("lifecycle_recovery_targets").values({
        operation_id: id, namespace: key.namespace, resource_id: key.id, revision: expectedRevision, position, action,
      }).onConflict(oc => oc.columns(["operation_id", "namespace", "resource_id"])
        .doUpdateSet(eb => ({ position: eb.ref("excluded.position"), action: eb.ref("excluded.action") }))
        .where("lifecycle_recovery_targets.position", "is", null)
        .whereRef("lifecycle_recovery_targets.revision", "=", "excluded.revision"))).changes)
        throw new Error("Recovery receipt does not match its stored command");
    });
    if (prior.status === "legacy") this.operation(id);
    return true;
  }

  receipt(id:string, command:Target) {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_recovery_targets").selectAll()
      .where("operation_id", "=", id).where("namespace", "=", command.key.namespace).where("resource_id", "=", command.key.id));
    if (!row || row.revision !== command.expectedRevision || row.action !== command.action)
      throw new Error("Recovery target does not match its stored command");
    return readReceipt(row);
  }

  record(id:string, result:Receipt) {
    const {key,revision,...data} = receipt.parse(result);
    if (!this.db.inTransaction) throw new Error("Recovery receipt requires a transaction");
    this.beforeWrite();
    if (!typedRun(this.db, dbSql.updateTable("lifecycle_recovery_targets")
      .set({ receipt_json: JSON.stringify(data) }).where("operation_id", "=", id)
      .where("namespace", "=", key.namespace).where("resource_id", "=", key.id)
      .where("revision", "=", revision).where("receipt_json", "is", null)
      .$if(data.status !== "unchanged", query =>
        query.where("action", "=", data.status === "queued" ? "queue-acquisition" : "repair-view"))).changes)
      throw new Error("Missing, mismatched or completed recovery target");
  }
}
