import type { Database } from "bun:sqlite";
import { z } from "zod";
import { reservationAction } from "@podible/engine/demand";
import { DemandStore, type ClaimInput } from "./demand";
import { AttemptStore, attemptScope } from "./attempts";
import { InventoryStore, provenFiles, reservedOrigins } from "./inventory";
import { equalCoverage, VersionStore } from "./versions";
import { ReleaseStore } from "./releases";
import { RegistrationJournal } from "./registration";
import { assertEligible, hasDefects } from "./defects";
export { assertEligible, blockedOffer, hasDefects, evidenceSchema, sourceSchema, stateKey } from "./defects";
export { ReleaseStore };
export type Owner = {id:string;jobId:number;key?:number};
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
    const rows = db.query<{reference:string},[string]>(
      "SELECT reference FROM lifecycle_events WHERE event=? LIMIT 2").all(event);
    if (rows.length) {
      const saved = JSON.parse(rows[0]!.reference);
      if (rows.length !== 1 || saved.digest !== digest || saved.receipt.commandId !== id)
        throw Error("Admission identity conflict");
      return saved.receipt;
    }
  }
  const receipt = commit(id);
  db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)",
    [anchor,event,JSON.stringify({digest,receipt}),new Date().toISOString()]);
  return receipt;
}
export { recordImports, confirmImport, importEvidence, type Incoming } from "./imports";
export { choiceSlots, consumerManifest, provenConsumers, provenFiles, provenOrigins, unprovenSources, versionsWithOrigins } from "./inventory";
export { migrateDecisions, attemptDemand, transferClaims, reservationManifest, type Authority } from "./attempts";
export { IncompletePublication } from "./versions";
export { DemandStore, AttemptStore, InventoryStore, VersionStore };
export { assertVersionMembership, fileManifest, lostVersionFiles, publicationFileUse, retainedVersionFiles } from "./versions";

type Request = Omit<ClaimInput,"source"> & { userId:number };
type Attempt = {
  id: string; reason: "initial" | "upgrade" | "recovery" | "reuse"; itemIds: readonly string[];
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
  constructor(private db: Database, private now = () => new Date().toISOString()) {
    if (!this.row("PRAGMA foreign_keys")?.foreign_keys) throw new Error("Foreign keys are required");
  }

  private row(sql: string, ...args: (string | number)[]) {
    return this.db.query<Record<string, unknown>, (string | number)[]>(sql).get(...args);
  }
  private record(items: readonly string[], event: string, reference: string, at: string) {
    for (const id of items) this.db.run(
      "INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)", [id,event,reference,at]);
  }
  private transaction<T>(fn: (at: string) => T) {
    return this.db.transaction(() => fn(this.now())).immediate();
  }

  // Forget catalog history only after the caller has retired outstanding work.
  // A work may have many attempts; none can take another work's bindings with it.
  forgetWork(work: string, scope: { attempts: string[]; requests: string[]; privateReleases: string[] }) {
    this.transaction(() => {
      new VersionStore(this.db).removeWork(work);
      const inventory = new InventoryStore(this.db);
      for (const id of scope.attempts) inventory.detach(id);
      new AttemptStore(this.db).removeForWork(work,scope.attempts);
      new ReleaseStore(this.db).removePrivate(scope.privateReleases);
      new DemandStore(this.db).removeWork(work,scope.requests);
    });
  }

  item(id: string) {
    const state = this.db.query<{ claims: number; evicted: number; active: string | null; staged: string | null }, [string]>(`
      SELECT EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id) AS evicted,
        (SELECT count(*) FROM lifecycle_demands WHERE item_id=i.id AND withdrawn_at IS NULL) claims,
        (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='active') active,
        (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='staged') staged
      FROM lifecycle_items i WHERE i.id=?`).get(id);
    if (!state) throw new Error("Unknown item");
    return { ...state, evicted: Boolean(state.evicted) };
  }
  history(id: string) {
    return this.db.query<{ event: string; reference: string; occurred_at: string }, [string]>(
      "SELECT event,reference,occurred_at FROM lifecycle_events WHERE item_id=? ORDER BY sequence").all(id);
  }

  // Range requests are not plays. Sample at most once per ten minutes per
  // version, counting distinct UTC days without retaining reader identities.
  accessed(item: string, version: string) {
    const at = this.now();
    this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'accessed',version_id,?3 FROM lifecycle_version_items
      WHERE item_id=?1 AND version_id=?2 AND NOT EXISTS (
        SELECT 1 FROM lifecycle_events WHERE item_id=?1 AND event='accessed'
          AND reference=?2 AND occurred_at>?4 AND occurred_at>=substr(?3,1,10)
      )`,[item,version,at,new Date(Date.parse(at)-600_000).toISOString()]);
  }

  usage(item: string, version: string) {
    return this.db.query<{days:number;latest:string|null},[string,string]>(`
      SELECT COUNT(DISTINCT substr(occurred_at,1,10)) days,MAX(occurred_at) latest
      FROM lifecycle_events WHERE item_id=? AND event='accessed' AND reference=?`).get(item,version)!;
  }
  status(id: string) {
    const status = this.row("SELECT status FROM lifecycle_acquisitions WHERE id=?", id)?.status;
    if (typeof status !== "string") throw new Error("Unknown acquisition");
    return status;
  }

  request(input: Request) {
    new DemandStore(this.db).submit({ ...input, source:"direct", mode:"new" },this.now());
  }

  withdraw(requestId: string, userId: number) {
    return this.transaction(at => {
      const plan = new DemandStore(this.db).withdraw(requestId,userId,at);
      if (!plan) throw new Error("No active request for this user");
      return plan;
    });
  }
  migrateStagedPublications() {
    const versions = new VersionStore(this.db);
    const batches = this.db.query<{id:string; owner:string|null; at:string},[]>(
      `SELECT DISTINCT p.version_id AS id,v.acquisition_id AS owner,v.created_at AS at
       FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
       WHERE p.status='staged' AND p.scope IS NULL`).all();
    for (const {id,owner,at} of batches) {
      if (!owner) throw new Error("Unowned staged publication");
      versions.adoptStaged(owner,id,at);
      this.assertStaged(owner,id);
    }
  }
  migratePublicationPins() {
    const versions = new VersionStore(this.db);
    const intents = this.db.query<{scope:string;owner:string|null;version:string;at:string},[]>(`
      SELECT scope,publisher_id AS owner,version_id AS version,created_at AS at
      FROM lifecycle_publication_intents ORDER BY scope`).all();
    for (const {scope,owner,version,at} of intents) {
      if (owner && scope===attemptScope(owner)) {
        this.assertStaged(owner,version);
        versions.migrateAttemptPin(owner,version,at);
      } else versions.requireRecoverablePublication(scope,version);
    }
  }
  assertStaged(id: string, versionId: string) {
    if (this.status(id) !== "open" ||
        !this.row("SELECT 1 FROM lifecycle_versions WHERE id=? AND acquisition_id=?",versionId,id) ||
        this.row("SELECT 1 FROM lifecycle_publications WHERE version_id=? AND status='active'",versionId))
      throw new Error("Publication no longer staged");
    const batch = VersionStore.batch(this.db,attemptScope(id),versionId);
    if (!batch || batch.publisher !== id || batch.revision !== 0) throw new Error("Publication no longer staged");
    if (!this.row("SELECT 1 FROM lifecycle_publication_scopes WHERE id=? AND revision=?",attemptScope(id),batch.revision))
      throw new Error("Scope changed during publication");
    const scope = new AttemptStore(this.db).scope(id);
    const members = scope.map(item => item.id);
    equalCoverage(members,batch.items);
    return {members,wanted:scope.filter(item => item.wanted).map(item => item.id)};
  }
  cancelStaged(id: string, versionId: string) {
    this.transaction(at => {
      const attempts = new AttemptStore(this.db);
      this.assertStaged(id,versionId);
      if (reservationAction(attempts.reservation(id)) !== "settle")
        throw new Error("Publication cancellation no longer authorized");
      new VersionStore(this.db).closeAttempt(id,versionId);
      attempts.finish(id,at,"cancelled");
    });
  }
  private open(id: string, transferId?: string) {
    const members = new AttemptStore(this.db).scope(id);
    if (!members.some(item => item.wanted))
      throw new Error("Acquisition is no longer active");
    if (transferId !== undefined && !this.row(`SELECT 1 FROM lifecycle_acquisition_transfers
      WHERE acquisition_id=? AND transfer_id=?`,id,transferId)) throw new Error("Unrelated transfer");
    return members.map(item => item.id);
  }

  qualify(input:Omit<Attempt,"id">, facts?:{independent:boolean;exclusive:boolean;availability:"any"|"present"|"missing"}) {
    equalCoverage(input.itemIds,input.itemIds);
    const availability = facts?.availability ?? (input.reason==="initial" ? "missing" :
      input.reason==="upgrade" || input.reason==="reuse" ? "present" : "any");
    for (const id of input.itemIds) {
      const item = this.item(id);
      if ((!facts?.independent && (!item.claims || item.evicted)) ||
          (availability==="missing" && item.active) || (availability==="present" && !item.active))
        throw new Error("Acquisition conflicts with current demand or availability");
      if ((facts?.exclusive ?? input.reason!=="reuse") && this.row(`SELECT 1 FROM lifecycle_acquisition_items ai
        JOIN lifecycle_acquisitions a ON ai.acquisition_id=a.id
        WHERE ai.reserved=1 AND ai.item_id=? AND a.status='open' AND a.reason!='reuse'`,id))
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
      else if (!this.row(`SELECT 1 FROM lifecycle_acquisitions a, lifecycle_releases r
        WHERE a.id=? AND a.status='cancelled' AND r.id=? AND r.provider=? AND r.external_id IS ?`,
        acquisitionId,release.id,release.provider,release.externalId))
        throw new Error("Expected cancelled registration");
      // A mirror contributes a new release to an already confirmed seed.
      // Its source is not the offer that originally registered the transfer.
      const seed = this.row(`SELECT t.offer_key FROM lifecycle_transfers t
        JOIN lifecycle_seed_files s ON s.transfer_id=t.id AND s.seeded_at IS NOT NULL AND s.file_id IS NOT NULL
        JOIN lifecycle_acquisitions a ON a.id=? AND a.reason='reuse' AND a.status='open'
        WHERE t.id=? AND t.registration_id IS NOT NULL`,acquisitionId,transfer.id);
      if (seed && this.row(`SELECT 1 FROM lifecycle_source_pairs
        WHERE acquisition_id=? AND transfer_id=? AND release_id<>?`,acquisitionId,transfer.id,release.id))
        throw Error("Mirror source changed");
      const offerKey = seed ? String(seed.offer_key) : release.id;
      new InventoryStore(this.db).assign(acquisitionId,{...transfer,offerKey},release.id,at);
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
      if (this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Reuse cannot publish");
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
    const rows = this.db.query<Origin & { files:string },[string,string]>(`
      SELECT o.release_id AS key,o.native_id AS infoHash,o.transfer_id AS transferId,o.client_id AS clientId,
        json_group_array(DISTINCT o.file_id ORDER BY o.file_id) AS files
      FROM (${provenFiles}) o
      WHERE o.version_id=?1 AND o.version_acquisition_id=?2 AND (
        o.choice_id IS NOT NULL OR (o.acquisition_id=?2 AND EXISTS (
          SELECT 1 FROM (${reservedOrigins}) WHERE version_id=?1 AND acquisition_id=?2))
      )
      GROUP BY o.acquisition_id,o.part ORDER BY o.position`).all(version,parent);
    if (!rows.length) throw new Error("Unrelated staged source");
    return rows.map(({files,...source}) => ({source,fileIds:sourceFiles.parse(JSON.parse(files))}));
  }

  activate(versionId:string, verifiedItems:readonly string[],
    baseline?:readonly {id:string;active:string|null}[]) {
    return this.transaction(at => {
      const id = this.row("SELECT acquisition_id FROM lifecycle_versions WHERE id=?",versionId)?.acquisition_id;
      if (typeof id !== "string") throw new Error("Unknown acquisition version");
      const {members,wanted} = this.assertStaged(id,versionId);
      if (baseline) equalCoverage(members,baseline.map(item=>item.id));
      for (const {source} of this.versionSources(versionId,id)) assertEligible(this.db,source.key,source.infoHash);
      const first = new VersionStore(this.db).promote({
        version:versionId,expected:baseline,wanted,verified:verifiedItems,partial:true,
        quality:this.row("SELECT reason FROM lifecycle_acquisitions WHERE id=?",id)?.reason==="upgrade" ? "replacement" : "initial",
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
    const rows = this.db.query<File & {item_id:string;release_id:string;native_id:string},[string]>(`
      SELECT p.item_id,f.id,f.path,f.size_bytes AS sizeBytes,o.release_id,o.native_id FROM lifecycle_publications p
      JOIN (${provenFiles}) o USING(version_id,item_id)
      JOIN lifecycle_files f ON f.id=o.file_id
      WHERE p.status='active' AND p.item_id IN (SELECT value FROM json_each(?))
      ORDER BY p.item_id,o.sequence,o.file_id`).all(JSON.stringify(members));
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

  reuse(acquisitionId: string, transferId: string, fileIds: readonly string[], registration:number, operation:string) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (!this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Not a reuse operation");
      const files = new Set([...this.reuseFiles(members).values()].flat().map(file => file.id));
      equalCoverage([...files],fileIds);
      new InventoryStore(this.db).recordSelectedSeed(transferId,registration,operation,at,files,acquisitionId);
      new AttemptStore(this.db).finish(acquisitionId,at);
      this.record(members,"reused",transferId,at);
    });
  }
}
