import type { Database } from "bun:sqlite";
import { z } from "zod";

export type TorrentOwnership = { backend:string|null; root_path:string|null; root_token:string|null; ownership_tag:string|null };
const locationSchema = z.strictObject({rootId:z.string().min(1),relativePath:z.string().min(1)});
export function torrentLocation(value:unknown) { return locationSchema.parse(value); }

const refSchema = z.strictObject({clientId:z.string().min(1),infoHash:z.string().min(1)});
export type RegistrationRef = z.infer<typeof refSchema>;
const owner = z.union([z.string().uuid(),z.string().regex(/^item:[a-f0-9]{64}$/)]);
const claimSchema = z.strictObject({
  operationId:owner, id:z.string().uuid(), generation:z.number().int().positive(),
  ref:refSchema,
  bindingDigest:z.string(), configurationDigest:z.string(), consumerRevision:z.string(),
});
type Claim = z.infer<typeof claimSchema>;
const digest = z.string().regex(/^[a-f0-9]{64}$/);
const counter = z.int().nonnegative();
export const removalProofSchema = z.strictObject({
  registration:digest, trackers:digest, seedSeconds:counter, announcedAt:z.array(counter).min(1),
});
export const removalPhases = ["planned","dispatching","uncertain","retired","aborted"] as const;
type RemovalPhase = typeof removalPhases[number];

// A direct dispatch may create its claim at send time. Otherwise a plan
// alone can never explain an absent record. Only a known unsent command
// may abort; a lost reply needs reconciliation under the original claim.
export function removalTransition(from: RemovalPhase | null, to: RemovalPhase) {
  switch (from) {
    case null: return to === "planned" || to === "dispatching";
    case "planned": return to === "dispatching" || to === "aborted";
    case "dispatching": return to !== "planned";
    case "uncertain": return to === "dispatching" || to === "retired";
    case "retired":
    case "aborted": return false;
  }
}

export const removalIntent = refSchema.extend({
  operationId:owner, fenceId:claimSchema.shape.id, fenceGeneration:claimSchema.shape.generation,
  phase:z.enum(removalPhases),
  createdAt:z.string(), updatedAt:z.string(), removalProof:removalProofSchema.nullish(),
});
type Intent = z.infer<typeof removalIntent>;
type Revisions = Pick<Claim,"bindingDigest"|"configurationDigest"|"consumerRevision">;
export type IntentContract<T extends Intent> = {
  schema: z.ZodType<T>;
  operation: z.ZodType<string>;
  revisions(value: T): Revisions;
};

function assertClaim(value: Intent, claim: Claim | null, expected: Revisions) {
  if (!claim || claim.operationId !== value.operationId || claim.id !== value.fenceId ||
      claim.generation !== value.fenceGeneration || claim.bindingDigest !== expected.bindingDigest ||
      claim.configurationDigest !== expected.configurationDigest || claim.consumerRevision !== expected.consumerRevision ||
      (claim.ref && (claim.ref.clientId !== value.clientId || claim.ref.infoHash !== value.infoHash)))
    throw new Error("Inconsistent retirement claim");
}

const terminal = (intent: Intent) => intent.phase === "retired" || intent.phase === "aborted";
const stateSchema = z.strictObject({
  useRevision:z.number().int().nonnegative(), generation:z.number().int().nonnegative(), retired:z.boolean(),
  users:z.array(z.strictObject({token:z.string().uuid(),operationId:z.string().uuid(),removing:z.literal(true).optional()})).max(128),
  claim:claimSchema.nullable(),
});
type State = z.infer<typeof stateSchema>;
// Index the authoritative rows, never a second list updated by each writer.
// Invalid JSON must be read and rejected, not silently treated as idle.
const pendingRows = "json_type(value_json,'$.claim') IS NOT 'null'";
const liveBinding = "json_extract(value_json,'$.phase')!='aborted'";
export function installRegistrationJournal(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_admissions(
      key TEXT PRIMARY KEY CHECK(length(key)=64), value_json TEXT NOT NULL CHECK(json_valid(value_json))
    ) STRICT;
    CREATE INDEX IF NOT EXISTS lifecycle_pending_admissions ON lifecycle_admissions(key) WHERE ${pendingRows};
    CREATE TABLE IF NOT EXISTS lifecycle_removals(
      key TEXT PRIMARY KEY, value_json TEXT NOT NULL CHECK(key IS json_extract(value_json,'$.operationId'))
    ) STRICT;
    CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_removal_owner
      ON lifecycle_removals(json_extract(value_json,'$.bindingKey')) WHERE ${liveBinding}`);
}

export function migrateRegistrationJournal(db: Database) {
  if (!db.inTransaction) throw new Error("Registration migration requires a transaction");
  installRegistrationJournal(db);
  const journal = new RegistrationJournal(db);
  for (const kind of ["intent","admission"]) {
    const prefix = "torrent-retirement:"+kind+":v1:";
    const insert = kind === "intent"
      ? db.query("INSERT INTO lifecycle_removals(key,value_json) VALUES(?,?)")
      : db.query("INSERT INTO lifecycle_admissions(key,value_json) VALUES(?,?)");
    for (const row of db.query<{key:string;value_json:string},[string]>(
      "SELECT key,value_json FROM app_state WHERE key GLOB ?").all(prefix+"*")) {
      const id = row.key.slice(prefix.length);
      const value = JSON.parse(row.value_json);
      if (kind === "intent") {
        if (removalIntent.strip().parse(value).operationId !== id) throw new Error("Retirement identity mismatch");
      } else {
        digest.parse(id);
        if (value?.claim && value.claim.ref === undefined) {
          const prior = db.query<{value_json:string},[string]>("SELECT value_json FROM lifecycle_removals WHERE key=?").get(value.claim.operationId);
          if (!prior) throw new Error("Missing retirement intent");
          value.claim.ref = refSchema.strip().parse(JSON.parse(prior.value_json));
        }
        stateSchema.parse(value);
      }
      insert.run(id,JSON.stringify(value));
    }
    db.run("DELETE FROM app_state WHERE key GLOB ?",[prefix+"*"]);
  }
  journal.pending();
  const bindings = "torrent-retirement:binding:v1:";
  for (const row of db.query<{key:string;value_json:string},[string]>(
    "SELECT key,value_json FROM app_state WHERE key GLOB ?").all(bindings+"*")) {
    if (journal.bindingOperation(row.key.slice(bindings.length)) !== JSON.parse(row.value_json))
      throw new Error("Conflicting retirement owner");
  }
  db.run("DELETE FROM app_state WHERE key GLOB ?",[bindings+"*"]);
  db.exec("DROP INDEX IF EXISTS lifecycle_pending_registrations");
}
export const journalDigest = (value: unknown) => new Bun.CryptoHasher("sha256").update(JSON.stringify(value)).digest("hex");
const key = (ref: RegistrationRef) => journalDigest([ref.clientId,ref.infoHash]);
type Table = "lifecycle_removals" | "lifecycle_admissions";

// A producer can be in flight before there is a transfer row. The durable
// identity is always the client plus native ID, never a catalog or job key.
export class RegistrationJournal {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  private read<T>(table:Table, name: string, schema: z.ZodType<T>): T | null {
    const row = this.db.query<{value_json:string},[string]>(`SELECT value_json FROM ${table} WHERE key=?`).get(name);
    return row ? schema.parse(JSON.parse(row.value_json)) : null;
  }

  private write(table:Table, name: string, value: unknown) {
    if (!this.db.inTransaction) throw new Error("Registration changes require a transaction");
    this.beforeWrite();
    const values = [name,JSON.stringify(value)];
    if (table === "lifecycle_removals")
      this.db.run(`INSERT INTO lifecycle_removals(key,value_json) VALUES(?,?)
        ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json`, values);
    else
      this.db.run(`INSERT INTO lifecycle_admissions(key,value_json) VALUES(?,?)
        ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json`, values);
  }

  intent<T extends Intent>(id: string, contract: IntentContract<T>) {
    const value = this.read("lifecycle_removals",contract.operation.parse(id),contract.schema);
    if (!value) return null;
    if (value.operationId !== id) throw new Error("Retirement operation changed identity");
    if (!terminal(value)) assertClaim(value,this.state(value).claim,contract.revisions(value));
    return value;
  }

  pendingIntents<T extends Intent>(contract: IntentContract<T>) {
    return this.pending().flatMap(({ref,claim}) => {
      if (!contract.operation.safeParse(claim.operationId).success) return [];
      const value = this.intent(claim.operationId,contract);
      if (!value || terminal(value) || value.clientId !== ref.clientId || value.infoHash !== ref.infoHash)
        throw new Error("Inconsistent pending retirement");
      return [value];
    });
  }

  bindingOperation(binding:string) {
    return this.db.query<{key:string},[string]>(`SELECT key FROM lifecycle_removals
      WHERE json_extract(value_json,'$.bindingKey')=? AND ${liveBinding}`).get(digest.parse(binding))?.key ?? null;
  }

  // Both creation and transition run under the same admission claim.
  // A terminal write must precede releasing it in the caller's transaction.
  private saveIntent<T extends Intent>(contract: IntentContract<T>, value: T, prior: T | null) {
    const next = contract.schema.parse(value);
    const saved = this.intent(next.operationId,contract);
    if (journalDigest(saved) !== journalDigest(prior) || !removalTransition(saved?.phase ?? null,next.phase))
      throw new Error("Retirement intent changed");
    assertClaim(next,this.state(next).claim,contract.revisions(next));
    if (saved && "bindingKey" in saved && (!("bindingKey" in next) || saved.bindingKey !== next.bindingKey))
      throw new Error("Retirement intent changed");
    this.write("lifecycle_removals",next.operationId,next);
    return next;
  }

  plan<T extends Intent>(contract:IntentContract<T>, proof:z.infer<typeof removalProofSchema>,
    reserve:()=>Omit<T,"phase"|"removalProof">|null) {
    return this.db.transaction(() => {
      const fields = reserve();
      if (!fields) return null;
      return this.saveIntent(contract,contract.schema.parse({...fields,phase:"planned",removalProof:proof}),null);
    }).immediate();
  }

  // Compare the receipt and fence in the same transaction as terminal
  // events and admission release. A stale observer cannot settle a retry.
  advance<T extends Intent>(contract:IntentContract<T>, prior:T, phase:Exclude<RemovalPhase,"planned">,
    updatedAt:string, reason:string, proof:z.infer<typeof removalProofSchema>|undefined,
    guard:()=>void, settled?:(value:T)=>void) {
    return this.db.transaction(() => {
      guard();
      const next = this.saveIntent(contract,{...prior,phase,updatedAt,
        ...("reason" in prior && {reason}),...(proof && {removalProof:proof})},prior);
      if (terminal(next)) {
        this.finish(next,next.operationId,{id:next.fenceId,generation:next.fenceGeneration},phase==="retired");
        settled?.(next);
      }
      return next;
    }).immediate();
  }

  state(ref: RegistrationRef): State {
    const state = this.read("lifecycle_admissions",key(ref),stateSchema);
    if (state?.claim && (state.retired || state.users.length || state.claim.generation!==state.generation))
      throw new Error("Inconsistent registration claim");
    return state ?? {useRevision:0,generation:0,retired:false,users:[],claim:null};
  }

  // Discovery never authorizes removal. A pending dispatch must be
  // reconciled by its original owner, even if a catalog index was lost.
  review(ref: RegistrationRef) {
    const state = this.state(ref);
    if (state.retired) return {status:"retired"} as const;
    if (state.claim) return {status:"pending"} as const;
    if (state.users.length) return {status:"busy"} as const;
    return {status:"idle",revision:state.useRevision} as const;
  }

  pending() {
    const rows = this.db.query<{key:string;value_json:string},[]>(`
      SELECT key,value_json FROM lifecycle_admissions WHERE ${pendingRows} ORDER BY key`).all();
    return rows.map(row => {
      const state = stateSchema.parse(JSON.parse(row.value_json));
      const claim = state.claim;
      if (!claim || state.retired || state.users.length || state.generation!==claim.generation)
        throw new Error("Inconsistent pending registration claim");
      const {ref} = claim;
      if (!ref || key(ref)!==row.key) throw new Error("Retirement claim belongs to another registration");
      return {ref,claim};
    });
  }

  assertWritable(ref: RegistrationRef, token?: string) {
    const state = this.state(ref);
    if (state.claim || state.retired || state.users.some(user => user.removing))
      throw new Error("Torrent record is retiring or retired; admission is blocked");
    if (token !== undefined && !state.users.some(user => user.token===token))
      throw new Error("Torrent binding is fenced against retirement or has no valid producer admission");
    return state;
  }

  // A mismatch is record-only cleanup, not a permanent retirement. Keep
  // exclusive admission across a lost daemon reply until absence is proven.
  canRemoveSeed(ref: RegistrationRef, operationId: string) {
    const state = this.state(ref);
    return !state.claim && !state.retired && state.users.length<=1 &&
      state.users.every(user => user.removing && user.operationId===operationId);
  }

  beginSeedRemoval(ref: RegistrationRef, operationId: string) {
    if (!this.canRemoveSeed(ref,operationId)) throw new Error("Seed registration still in use");
    const state = this.state(ref);
    if (state.users.length) return;
    state.users.push({operationId:z.string().uuid().parse(operationId),token:crypto.randomUUID(),removing:true});
    state.useRevision++;
    this.write("lifecycle_admissions",key(ref),state);
  }

  finishSeedRemoval(ref: RegistrationRef, operationId: string) {
    const state = this.state(ref);
    if (state.users.length!==1 || !this.canRemoveSeed(ref,operationId)) throw new Error("Missing seed removal claim");
    state.users = [];
    state.useRevision++;
    this.write("lifecycle_admissions",key(ref),state);
  }

  admit(ref: RegistrationRef, operationId: string) {
    z.string().uuid().parse(operationId);
    const current = this.assertWritable(ref);
    const prior = current.users.find(user => user.operationId===operationId);
    if (prior) return prior.token;
    if (current.users.length>=128) throw new Error("Torrent record admission budget exhausted");
    const token = crypto.randomUUID();
    current.users.push({token,operationId});
    current.useRevision++;
    this.write("lifecycle_admissions",key(ref),current);
    return token;
  }

  settleAdd(ref: RegistrationRef, operationId: string | undefined, required: boolean) {
    const hold = this.state(ref).users.find(user => user.operationId === operationId && !user.removing);
    if (hold) this.release(ref,hold.token);
    else if (required) throw new Error("Missing original download admission");
  }

  release(ref: RegistrationRef, token: string) {
    const current = this.assertWritable(ref,token);
    current.users = current.users.filter(user => user.token!==token);
    current.useRevision++;
    this.write("lifecycle_admissions",key(ref),current);
  }

  claim(ref: RegistrationRef, input: Omit<Claim,"id"|"generation"|"ref">) {
    const current = this.state(ref);
    if (current.retired || current.users.length) throw new Error("Registration still in use or retired");
    if (current.claim) {
      const prior = current.claim;
      if (prior.operationId!==input.operationId || prior.bindingDigest!==input.bindingDigest ||
          prior.configurationDigest!==input.configurationDigest || prior.consumerRevision!==input.consumerRevision)
        throw new Error("Another retirement owns this torrent record");
      return prior;
    }
    const pending = this.pending();
    if (!input.operationId.startsWith("item:") && pending.filter(p => !p.claim.operationId.startsWith("item:")).length>=5)
      throw new Error("Retirement claim budget exhausted");
    if (pending.some(p => p.claim.operationId===input.operationId) || this.db.query("SELECT 1 FROM lifecycle_removals WHERE key=?").get(input.operationId))
      throw new Error("Retirement already claimed");
    current.claim = claimSchema.parse({...input,ref,id:crypto.randomUUID(),generation:++current.generation});
    this.write("lifecycle_admissions",key(ref),current);
    return current.claim;
  }

  finish(ref: RegistrationRef, operationId: string, claim: Pick<Claim,"id"|"generation">, retired: boolean) {
    const current = this.state(ref);
    if (current.claim?.id!==claim.id || current.claim.generation!==claim.generation ||
        current.claim.operationId!==operationId)
      throw new Error("Torrent retirement claim changed before completion");
    current.claim = null;
    current.retired = retired;
    this.write("lifecycle_admissions",key(ref),current);
  }
}
