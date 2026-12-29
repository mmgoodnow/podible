import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { reservationAction } from "@podible/engine/demand";
import { DemandStore, type ClaimInput } from "./demand";
import { AttemptStore, attemptScope } from "./attempts";
import { InventoryStore, provenFiles, reservedOrigins } from "./inventory";
import { equalCoverage, VersionStore } from "./versions";
import { ReleaseStore } from "./releases";
import { forgetJournals } from "./engine-journal";
import { RegistrationJournal } from "./registration";
import { assertEligible, hasDefects } from "./defects";
export { assertEligible, blockedOffer, hasDefects, evidenceSchema, sourceSchema, stateKey } from "./defects";
export { ReleaseStore };
export type Owner = {id:string;key?:number};
type Allocation = {acquisition:Owner;shared:boolean};
export type Receipt = {
  commandId:string;
  primary?:Allocation;
  all:Allocation[];
  satisfied:string[];
  deferred:string[];
};

// Keep the receipt in the work's history. Neither mutable execution checkpoints
// nor provider payloads are part of the idempotency record.
export function admitOnce(db:Database, commandId:string|undefined, digest:string, anchor:string,
  commit:(id:string)=>Receipt):Receipt {
  if (!db.inTransaction) throw Error("Admission requires a transaction");
  const id = commandId ?? crypto.randomUUID();
  const event = "admission:"+id;
  if (commandId !== undefined) {
    if (!id.length) throw Error("Missing admission identity");
    const rows = typedAll(db, dbSql.selectFrom("lifecycle_events").select("reference")
      .where("event", "=", event).limit(2));
    if (rows.length) {
      const saved = JSON.parse(rows[0]!.reference);
      if (rows.length !== 1 || saved.digest !== digest || saved.receipt.commandId !== id)
        throw Error("Admission identity conflict");
      return saved.receipt;
    }
  }
  const receipt = commit(id);
  typedRun(db, dbSql.insertInto("lifecycle_events").values({
      item_id: anchor, event, reference: JSON.stringify({digest,receipt}),
      occurred_at: new Date().toISOString(),
    }));
  return receipt;
}
export { recordImports, confirmImport, importEvidence, type Incoming } from "./imports";
export { choiceSlots, consumerManifest, provenConsumers, provenFiles, provenOrigins, unprovenSources, versionsWithOrigins } from "./inventory";
export { attemptDemand, attemptScope, transferClaims, incompleteClaims, reservationManifest, type Authority } from "./attempts";
export { IncompletePublication } from "./versions";
export { DemandStore, AttemptStore, InventoryStore, VersionStore };
export { assertVersionMembership, fileManifest, lostVersionFiles, publicationFileUse, retainedVersionFiles } from "./versions";

type Request = Omit<ClaimInput,"source"> & { userId:number };
type Attempt = {
  id: string; reason: "initial" | "upgrade" | "recovery"; itemIds: readonly string[];
};
type Attachment = {
  acquisitionId: string;
  release: { id: string; provider: string; externalId: string };
  transfer: { id: string; clientId: string; nativeId: string };
};
type Stage = {
  acquisitionId: string; transferId: string; versionId: string; releaseId: string;
  sources?: readonly { transferId: string; releaseId: string; fileIds: readonly string[] }[];
  items: readonly { itemId: string; files: readonly { id: string; path: string; sizeBytes: number }[] }[];
};

const sourceFiles = z.array(z.string()).min(1);

/** All commands run after, never across, external I/O. Staging records exactly
 * what must be verified. Only activation can replace a current publication. */
export class LifecycleStore {
  constructor(private db: Database, private now = () => new Date().toISOString(),
    private readonly beforeWrite: () => void = () => {}) {
    if (!db.query<{foreign_keys:number}, []>("PRAGMA foreign_keys").get()?.foreign_keys) throw new Error("Foreign keys are required");
  }

  private record(items: readonly string[], event: string, reference: string, at: string) {
    for (const id of items) typedRun(this.db, dbSql.insertInto("lifecycle_events").values({ item_id: id, event, reference, occurred_at: at }));
  }
  private transaction<T>(fn: (at: string) => T) {
    return this.db.transaction(() => {
      this.beforeWrite();
      return fn(this.now());
    }).immediate();
  }

  // Forget catalog history only after the caller has retired outstanding work.
  // A work may have many attempts; none can take another work's bindings with it.
  forgetWork(work: string, scope: { attempts: string[]; requests: string[]; privateReleases: string[] }) {
    this.transaction(() => {
      forgetJournals(this.db,scope.attempts);
      new VersionStore(this.db).removeWork(work);
      const inventory = new InventoryStore(this.db);
      for (const id of scope.attempts) inventory.detach(id);
      new AttemptStore(this.db).removeForWork(work,scope.attempts);
      new ReleaseStore(this.db).removePrivate(scope.privateReleases);
      new DemandStore(this.db).removeWork(work,scope.requests);
    });
  }

  item(id: string) {
    const state = typedGet(this.db, sql<{ claims: number; evicted: number; active: string | null; staged: string | null }>`
      SELECT EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id) AS evicted,
        (SELECT count(*) FROM lifecycle_demands WHERE item_id=i.id AND withdrawn_at IS NULL) claims,
        (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='active') active,
        (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='staged') staged
      FROM lifecycle_items i WHERE i.id=${id}`);
    if (!state) throw new Error("Unknown item");
    return { ...state, evicted: Boolean(state.evicted) };
  }
  history(id: string) {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_events").select(["event", "reference", "occurred_at"])
      .where("item_id", "=", id).orderBy("sequence"));
  }

  // Range requests are not plays. Sample at most once per ten minutes per
  // version, counting distinct UTC days without retaining reader identities.
  accessed(item: string, version: string) {
    this.transaction(at => typedRun(this.db, sql`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'accessed',version_id,${at} FROM lifecycle_version_items
      WHERE item_id=${item} AND version_id=${version} AND NOT EXISTS (
        SELECT 1 FROM lifecycle_events WHERE item_id=${item} AND event='accessed'
          AND reference=${version} AND occurred_at>${new Date(Date.parse(at)-600_000).toISOString()} AND occurred_at>=substr(${at},1,10)
      )`));
  }

  usage(item: string, version: string) {
    return typedGet(this.db, sql<{days:number;latest:string|null}>`
      SELECT COUNT(DISTINCT substr(occurred_at,1,10)) days,MAX(occurred_at) latest
      FROM lifecycle_events WHERE item_id=${item} AND event='accessed' AND reference=${version}`)!;
  }
  status(id: string) {
    const status = typedGet(this.db, dbSql.selectFrom("lifecycle_acquisitions").select("status").where("id", "=", id))?.status;
    if (typeof status !== "string") throw new Error("Unknown acquisition");
    return status;
  }

  request(input: Request) {
    this.transaction(at => new DemandStore(this.db).submit({ ...input, source:"direct", mode:"new" },at));
  }

  withdraw(requestId: string, userId: number) {
    return this.transaction(at => {
      const plan = new DemandStore(this.db).withdraw(requestId,userId,at);
      if (!plan) throw new Error("No active request for this user");
      return plan;
    });
  }
  // A checkpoint can attest to publisher I/O, never choose the version.
  // Before a projection is reserved, an interrupted import has only the
  // version recorded by this exact acquisition. Never adopt a peer's batch.
  publication(owner:string,scope:string) {
    const batch = VersionStore.batch(this.db,scope);
    if (batch?.publisher===owner) return batch.version;
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_versions").select("id")
      .where("acquisition_id", "=", owner).limit(2));
    if (rows.length>1 || (batch && rows[0]?.id===batch.version)) throw Error("Ambiguous publication owner");
    return rows[0]?.id;
  }

  assertStaged(id: string, expected?: string) {
    const batch = VersionStore.batch(this.db,attemptScope(id),expected);
    if (!batch || batch.publisher !== id || batch.revision !== 0) throw new Error("Publication no longer staged");
    const versionId = batch.version;
    if (this.status(id) !== "open" ||
        !typedGet(this.db, dbSql.selectFrom("lifecycle_versions").select("id").where("id", "=", versionId)
          .where("acquisition_id", "=", id)) ||
        typedGet(this.db, dbSql.selectFrom("lifecycle_publications").select("version_id")
          .where("version_id", "=", versionId).where("status", "=", "active")))
      throw new Error("Publication no longer staged");
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_publication_scopes").select("id")
      .where("id", "=", attemptScope(id)).where("revision", "=", batch.revision)))
      throw new Error("Scope changed during publication");
    const scope = new AttemptStore(this.db).scope(id);
    equalCoverage(scope.map(item => item.id),batch.items);
    return {version:versionId,wanted:scope.filter(item => item.wanted).map(item => item.id)};
  }
  cancelStaged(id: string, versionId: string) {
    this.transaction(at => {
      const attempts = new AttemptStore(this.db);
      this.assertStaged(id,versionId);
      if (reservationAction(attempts.reservation(id)) !== "settle")
        throw new Error("Publication cancellation no longer authorized");
      new VersionStore(this.db).close(attemptScope(id),versionId);
      attempts.finish(id,at,"cancelled");
    });
  }
  private open(id: string, transferId?: string) {
    const members = new AttemptStore(this.db).scope(id);
    if (!members.some(item => item.wanted))
      throw new Error("Acquisition is no longer active");
    if (transferId !== undefined && !typedGet(this.db, dbSql.selectFrom("lifecycle_acquisition_transfers").select("acquisition_id")
      .where("acquisition_id", "=", id).where("transfer_id", "=", transferId))) throw new Error("Unrelated transfer");
    return members.map(item => item.id);
  }

  qualify(input:Omit<Attempt,"id">, facts?:{independent:boolean;exclusive:boolean;availability:"any"|"present"|"missing"}) {
    equalCoverage(input.itemIds,input.itemIds);
    const availability = facts?.availability ?? (input.reason==="initial" ? "missing" :
      input.reason==="upgrade" ? "present" : "any");
    for (const id of input.itemIds) {
      const item = this.item(id);
      if ((!facts?.independent && (!item.claims || item.evicted)) ||
          (availability==="missing" && item.active) || (availability==="present" && !item.active))
        throw new Error("Acquisition conflicts with current demand or availability");
      if (facts?.exclusive !== false && typedGet(this.db, dbSql.selectFrom("lifecycle_acquisition_items as ai")
        .innerJoin("lifecycle_acquisitions as a", "ai.acquisition_id", "a.id")
        .select("a.id").where("ai.reserved", "=", 1).where("ai.item_id", "=", id).where("a.status", "=", "open")))
        throw new Error("An acquisition already owns this item");
    }
  }

  begin(input: Attempt) {
    this.transaction(at => {
      this.qualify(input);
      new AttemptStore(this.db).start({ ...input, createdAt: at });
    });
  }
  // Reserve identities before dispatch, but never report an unconfirmed add as a consumer.
  reserveSource({ acquisitionId, release, transfer }: Attachment) {
    this.transaction(() => {
      this.open(acquisitionId);
      new RegistrationJournal(this.db).assertWritable({clientId:transfer.clientId,infoHash:transfer.nativeId});
      new ReleaseStore(this.db).register(release);
      new InventoryStore(this.db).register(transfer);
    });
  }

  attach(input: Attachment, phase: "active" | "settle-add" = "active") {
    const { acquisitionId, release, transfer } = input;
    this.transaction(at => {
      if (phase === "active") this.reserveSource(input);
      else if (!typedGet(this.db, dbSql.selectFrom(["lifecycle_acquisitions as a", "lifecycle_releases as r"])
        .select("a.id").where("a.id", "=", acquisitionId).where("a.status", "=", "cancelled")
        .where("r.id", "=", release.id).where("r.provider", "=", release.provider).where("r.external_id", "is", release.externalId)))
        throw new Error("Expected cancelled registration");
      new InventoryStore(this.db).assign(acquisitionId,{...transfer,offerKey:release.id},release.id,at);
    });
  }

  exhausted(acquisitionId: string) {
    this.transaction(at => {
      this.record(this.open(acquisitionId),"exhausted",acquisitionId,at);
      new AttemptStore(this.db).finish(acquisitionId,at);
    });
  }
  stage({ acquisitionId, transferId, releaseId, versionId, items, sources }: Stage) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      equalCoverage(members,items.map(item => item.itemId));
      const inventory = new InventoryStore(this.db);
      const versions = new VersionStore(this.db);
      const fileIds = [...new Set(items.flatMap(item => item.files.map(file => file.id)))];
      const parts = sources ?? [{transferId,releaseId,fileIds}];
      if (parts[0]?.transferId !== transferId || parts[0].releaseId !== releaseId ||
          parts.some(part => !part.fileIds.length) || new Set(parts.map(part => part.transferId)).size !== parts.length ||
          new Set(parts.map(part => part.releaseId)).size !== parts.length)
        throw new Error("Missing or ambiguous staged source");
      equalCoverage(fileIds,parts.flatMap(part => part.fileIds));
      const positions = new Map<string,number>();
      for (const [index,part] of parts.entries()) {
        inventory.requirePair(acquisitionId,part.transferId,part.releaseId);
        for (const file of part.fileIds) positions.set(file,index);
      }
      for (const { files } of items) for (const file of files) inventory.claim(file);
      versions.record({ id: versionId, acquisitionId, createdAt: at, items: items.map(({ itemId, files }) =>
        ({ itemId, files: files.map(({ id }, sequence) => ({ id, sequence, part:positions.get(id)! })) })) });
      versions.ensureScope(attemptScope(acquisitionId));
      versions.begin(attemptScope(acquisitionId),0,at,versionId,members,acquisitionId);
      for (const [index,part] of parts.entries())
        inventory.source(versionId,acquisitionId,part.transferId,part.releaseId,index);
      this.record(members,"staged",versionId,at);
    });
  }

  // Start with the files, not just the surviving origins. A lost contribution
  // must never make a multipart version look like a healthy singleton.
  versionSources(version: string, parent: string) {
    type Origin = { key:string; infoHash:string; transferId:string; clientId:string };
    const rows = typedAll(this.db, sql<Origin & { files:string }>`
      SELECT o.release_id AS key,o.native_id AS infoHash,o.transfer_id AS transferId,o.client_id AS clientId,
        json_group_array(DISTINCT o.file_id ORDER BY o.file_id) AS files
      FROM (${sql.raw(provenFiles)}) o
      WHERE o.version_id=${version} AND o.version_acquisition_id=${parent} AND (
        o.choice_id IS NOT NULL OR (o.acquisition_id=${parent} AND EXISTS (
          SELECT 1 FROM (${sql.raw(reservedOrigins)}) WHERE version_id=${version} AND acquisition_id=${parent}))
      )
      GROUP BY o.acquisition_id,o.part ORDER BY o.position`);
    if (!rows.length) throw new Error("Unrelated staged source");
    return rows.map(({files,...source}) => ({source,fileIds:sourceFiles.parse(JSON.parse(files))}));
  }

  activate(versionId:string, verifiedItems:readonly string[],
    baseline?:readonly {id:string;active:string|null}[]) {
    return this.transaction(at => {
      const id = typedGet(this.db, dbSql.selectFrom("lifecycle_versions").select("acquisition_id")
        .where("id", "=", versionId))?.acquisition_id;
      if (typeof id !== "string") throw new Error("Unknown acquisition version");
      const {wanted} = this.assertStaged(id,versionId);
      for (const {source} of this.versionSources(versionId,id)) assertEligible(this.db,source.key,source.infoHash);
      const first = new VersionStore(this.db).promote({
        version:versionId,expected:baseline,wanted,verified:verifiedItems,partial:true,
        quality:typedGet(this.db, dbSql.selectFrom("lifecycle_acquisitions").select("reason").where("id", "=", id))?.reason==="upgrade" ? "replacement" : "initial",
        fence:{scope:attemptScope(id),revision:0},finishAt:at,
      });
      if (!first) throw Error("Candidate comparison baseline changed");
      return first;
    });
  }
  // A partial withdrawal does not shrink the torrent's required file set.
  // Check before registration and again inside the transaction recording it.
  reuseFiles(members: readonly string[]) {
    type File = {id:string; path:string; sizeBytes:number};
    const files = new Map(members.map(item => [item,[] as File[]]));
    const rows = typedAll(this.db, sql<File & {item_id:string;release_id:string;native_id:string}>`
      SELECT p.item_id,f.id,f.path,f.size_bytes AS sizeBytes,o.release_id,o.native_id FROM lifecycle_publications p
      JOIN (${sql.raw(provenFiles)}) o USING(version_id,item_id)
      JOIN lifecycle_files f ON f.id=o.file_id
      WHERE p.status='active' AND p.item_id IN (SELECT value FROM json_each(${JSON.stringify(members)}))
      ORDER BY p.item_id,o.sequence,o.file_id`);
    // A mirror can be healthy while its source bytes are not. Check the
    // actual contribution again under the same transaction as the seed.
    const checked = hasDefects(this.db) ? new Set<string>() : null;
    for (const {item_id,release_id,native_id,...file} of rows) {
      if (checked) {
        const key = JSON.stringify([release_id,native_id]);
        if (!checked.has(key)) assertEligible(this.db,release_id,native_id);
        checked.add(key);
      }
      files.get(item_id)!.push(file);
    }
    if (members.some(id => !files.get(id)!.length)) throw new Error("Missing active files or origins");
    return files;
  }

}
