import type { Database } from "bun:sqlite";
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
type Row = { namespace:string; resource_id:string; revision:string; action:Target["action"] | null; receipt_json:string | null };
const descriptor = (batch: Target[]) => new Bun.CryptoHasher("sha256").update(JSON.stringify(batch)).digest("hex");

function readReceipt(row: Row) {
  return row.receipt_json === null ? null : {
    key: {namespace:row.namespace, id:row.resource_id}, revision:row.revision,
    ...outcome.parse(JSON.parse(row.receipt_json)),
  };
}

export class RecoveryStore {
  constructor(private readonly db: Database) {}

  operation(requested?: string) {
    const operationId = requested ?? this.db.query<{operation_id:string},[]>(
      "SELECT operation_id FROM lifecycle_recovery_operations ORDER BY sequence DESC LIMIT 1").get()?.operation_id ?? null;
    const binding = operationId && this.db.query<{descriptor:string},[string]>(
      "SELECT descriptor FROM lifecycle_recovery_operations WHERE operation_id=?").get(operationId);
    if (!operationId || !binding) return {status:"not-found", operationId} as const;
    const rows = this.db.query<Row,[string]>(
      "SELECT * FROM lifecycle_recovery_targets WHERE operation_id=? ORDER BY position").all(operationId);
    if (!rows.some(row => row.action !== null)) return {status:"legacy", operationId} as const;
    const batch = targets.parse(rows.map(row => ({
      key:{namespace:row.namespace,id:row.resource_id}, expectedRevision:row.revision, action:row.action,
    })));
    if (descriptor(batch) !== binding.descriptor) throw new Error("Recovery command does not match its stored binding");
    return {status:"recorded", command:{operationId, targets:batch}, receipts:rows.flatMap(row => readReceipt(row) ?? [])} as const;
  }

  bind(command: {operationId:string; targets:Target[]}) {
    if (!this.db.inTransaction) throw new Error("Recovery binding requires a transaction");
    const id = z.string().uuid().parse(command.operationId), batch = targets.parse(command.targets);
    const hash = descriptor(batch);
    const prior = this.operation(id);
    if (prior.status === "recorded") return descriptor(prior.command.targets) === hash;
    if (prior.status === "legacy") {
      if (!this.db.query("SELECT 1 FROM lifecycle_recovery_operations WHERE operation_id=? AND descriptor=?").get(id,hash))
        return false;
    } else {
      if (this.db.query("SELECT 1 FROM lifecycle_recovery_operations LIMIT 1 OFFSET ?").get(operationLimit-1)) return "limit" as const;
      this.db.run("INSERT INTO lifecycle_recovery_operations(operation_id,descriptor) VALUES(?,?)",[id,hash]);
    }
    // Digest-only commands may already have receipts. Attach them only at the original revision.
    batch.forEach(({key,expectedRevision,action},position) => {
      if (!this.db.run(`INSERT INTO lifecycle_recovery_targets(operation_id,namespace,resource_id,revision,position,action)
        VALUES(?,?,?,?,?,?) ON CONFLICT(operation_id,namespace,resource_id) DO UPDATE
        SET position=excluded.position,action=excluded.action WHERE position IS NULL AND revision=excluded.revision`,
        [id,key.namespace,key.id,expectedRevision,position,action]).changes)
        throw new Error("Recovery receipt does not match its stored command");
    });
    if (prior.status === "legacy") this.operation(id);
    return true;
  }

  receipt(id:string, command:Target) {
    const row = this.db.query<Row,[string,string,string]>(`SELECT * FROM lifecycle_recovery_targets
      WHERE operation_id=? AND namespace=? AND resource_id=?`).get(id,command.key.namespace,command.key.id);
    if (!row || row.revision !== command.expectedRevision || row.action !== command.action)
      throw new Error("Recovery target does not match its stored command");
    return readReceipt(row);
  }

  record(id:string, result:Receipt) {
    const {key,revision,...data} = receipt.parse(result);
    if (!this.db.inTransaction || !this.db.run(`UPDATE lifecycle_recovery_targets SET receipt_json=?
      WHERE operation_id=? AND namespace=? AND resource_id=? AND revision=? AND receipt_json IS NULL
        AND (?='unchanged' OR action=?)`, [JSON.stringify(data),id,key.namespace,key.id,revision,data.status,
      data.status === "queued" ? "queue-acquisition" : "repair-view"]).changes)
      throw new Error("Missing, mismatched or completed recovery target");
  }
}

export function migrateRecoveryStore(db:Database) {
  const store = new RecoveryStore(db);
  db.transaction(() => {
    const legacy = new Map(db.query<{key:string;value_json:string},[]>(`SELECT key,value_json FROM app_state
      WHERE key='recovery-operation-index' OR key GLOB 'recovery-operation:*'`).all().map(row => [row.key, row.value_json]));
    if (!legacy.size) return;
    const index = z.array(z.string().uuid()).max(operationLimit).parse(JSON.parse(legacy.get("recovery-operation-index") ?? "[]"));
    legacy.delete("recovery-operation-index");
    const binding = z.strictObject({descriptor:digest, targets:targets.optional()});
    for (const id of index) {
      const name = "recovery-operation:" + id;
      const prior = binding.parse(JSON.parse(legacy.get(name) ?? "null"));
      legacy.delete(name);
      db.run("INSERT INTO lifecycle_recovery_operations(operation_id,descriptor) VALUES(?,?)",[id,prior.descriptor]);
      if (prior.targets && store.bind({operationId:id,targets:prior.targets}) !== true)
        throw new Error("Invalid recovery command digest");
      for (const [path,json] of legacy) {
        if (!path.startsWith(name + ":")) continue;
        const result = receipt.parse(JSON.parse(json));
        const {key,revision,...data} = result;
        if (path !== [name,key.namespace,key.id].join(":")) throw new Error("Invalid recovery receipt identity");
        if (prior.targets) store.record(id,result);
        else db.run(`INSERT INTO lifecycle_recovery_targets(operation_id,namespace,resource_id,revision,receipt_json)
          VALUES(?,?,?,?,?)`,[id,key.namespace,key.id,revision,JSON.stringify(data)]);
        legacy.delete(path);
      }
    }
    if (legacy.size) throw new Error("Unindexed recovery records");
    db.run("DELETE FROM app_state WHERE key='recovery-operation-index' OR key GLOB 'recovery-operation:*'");
  })();
}
