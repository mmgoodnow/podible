import type { Database } from "bun:sqlite";
import { z } from "zod";
import { reservationAction } from "@podible/engine/demand";
import { DemandStore } from "./demand";
import { AttemptStore, attemptScope } from "./attempts";
import { InventoryStore, provenFiles, reservedOrigins } from "./inventory";
import { VersionStore } from "./versions";
import { ReleaseStore } from "./releases";
import { RegistrationJournal } from "./registration";
import { assertEligible, hasDefects } from "./defects";
export { assertEligible, blockedOffer, hasDefects, evidenceSchema, sourceSchema, stateKey } from "./defects";
export { ReleaseStore };
export { recordImports, confirmImport, importEvidence, type Incoming } from "./imports";
export { choiceSlots, consumerManifest, provenConsumers, provenFiles, provenOrigins, unprovenSources, versionsWithOrigins } from "./inventory";
export { migrateDecisions, attemptDemand, transferClaims, reservationManifest, type Authority } from "./attempts";
export { IncompletePublication } from "./versions";
export { DemandStore, AttemptStore, InventoryStore, VersionStore };
export { assertVersionMembership, fileManifest, publicationFileUse, retainedVersionFiles } from "./versions";

type Request = {
  id: string; userId: number; workId: string; family: string;
  items: readonly { id: string; format: string; policyKey: string }[];
};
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

function equalCoverage(expected: readonly string[], actual: readonly string[]) {
  const ids = new Set(actual);
  if (!ids.size || ids.size !== actual.length || ids.size !== expected.length || !expected.every(id => ids.has(id)))
    throw new Error("Incomplete or ambiguous item coverage");
}

/** All commands run after, never across, external I/O. Staging records exactly
 * what must be verified. Only activation can replace a current publication. */
export class LifecycleStore {
  constructor(private db: Database, private now = () => new Date().toISOString()) {
    if (!this.row("PRAGMA foreign_keys")?.foreign_keys) throw new Error("Foreign keys are required");
  }

  private row(sql: string, ...args: (string | number)[]) {
    return this.db.query<Record<string, unknown>, (string | number)[]>(sql).get(...args);
  }
  private ids(sql: string, ...args: (string | number)[]) {
    return this.db.query<{ id: string }, (string | number)[]>(sql).all(...args).map(row => row.id);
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
    new DemandStore(this.db).request({ ...input, source: "direct" }, this.now());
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
  assertStaged(id: string, versionId: string) {
    if (this.status(id) !== "open" ||
        !this.row("SELECT 1 FROM lifecycle_versions WHERE id=? AND acquisition_id=?",versionId,id) ||
        this.row("SELECT 1 FROM lifecycle_publications WHERE version_id=? AND status='active'",versionId))
      throw new Error("Publication no longer staged");
    const batch = VersionStore.batch(this.db,attemptScope(id),versionId);
    if (!batch || batch.publisher !== id || batch.revision !== 0) throw new Error("Publication no longer staged");
    if (!this.row("SELECT 1 FROM lifecycle_publication_scopes WHERE id=? AND revision=?",attemptScope(id),batch.revision))
      throw new Error("Scope changed during publication");
    equalCoverage(this.members(id),batch.items);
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
  private members(id: string) {
    return this.ids("SELECT item_id AS id FROM lifecycle_acquisition_items WHERE reserved=1 AND acquisition_id=?",id);
  }
  private open(id: string, transferId?: string) {
    const members = this.members(id);
    if (this.status(id) !== "open" || !new AttemptStore(this.db).wanted(id).length)
      throw new Error("Acquisition is no longer active");
    if (transferId !== undefined && !this.row(`SELECT 1 FROM lifecycle_acquisition_transfers
      WHERE acquisition_id=? AND transfer_id=?`,id,transferId)) throw new Error("Unrelated transfer");
    return members;
  }

  begin(input: Attempt) {
    this.transaction(at => {
      equalCoverage(input.itemIds,input.itemIds);
      for (const id of input.itemIds) {
        const item = this.item(id);
        if (!item.claims || item.evicted || (input.reason === "initial" && item.active) ||
            ((input.reason === "upgrade" || input.reason === "reuse") && !item.active))
          throw new Error("Acquisition conflicts with current demand or availability");
        if (input.reason !== "reuse" && this.row(`SELECT 1 FROM lifecycle_acquisition_items ai
          JOIN lifecycle_acquisitions a ON ai.acquisition_id=a.id
          WHERE ai.reserved=1 AND ai.item_id=? AND a.status='open' AND a.reason!='reuse'`,id))
          throw new Error("An acquisition already owns this item");
      }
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
      else if (!this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND status='cancelled'",acquisitionId))
        throw new Error("Expected cancelled registration");
      const inventory = new InventoryStore(this.db);
      new ReleaseStore(this.db).attach(acquisitionId,release.id);
      inventory.attach(acquisitionId,transfer.id,at);
      inventory.pair(acquisitionId,transfer.id,release.id);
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
        o.role='inline' OR (o.choice_id IS NULL AND o.acquisition_id=?2 AND EXISTS (
          SELECT 1 FROM (${reservedOrigins}) WHERE version_id=?1 AND acquisition_id=?2))
      )
      GROUP BY o.acquisition_id,o.part ORDER BY o.position`).all(version,parent);
    if (!rows.length) throw new Error("Unrelated staged source");
    return rows.map(({files,...source}) => ({source,fileIds:sourceFiles.parse(JSON.parse(files))}));
  }

  activate(versionId: string, verifiedItems: readonly string[]) {
    this.transaction(at => {
      const id = this.row("SELECT acquisition_id FROM lifecycle_versions WHERE id=?",versionId)?.acquisition_id;
      if (typeof id !== "string") throw new Error("Unknown acquisition version");
      const members = this.open(id);
      // A pack's file inventory stays intact even if only part is still
      // requested. Never activate a member added back during verification.
      const wanted = new AttemptStore(this.db).wanted(id);
      equalCoverage(wanted,verifiedItems);
      const sources = this.versionSources(versionId,id);
      for (const {source} of sources) assertEligible(this.db,source.key,source.infoHash);
      this.assertStaged(id,versionId);
      new VersionStore(this.db).promote(versionId,members,wanted,{scope:attemptScope(id),revision:0});
      new VersionStore(this.db).closeAttempt(id,versionId);
      this.record(wanted,"activated",versionId,at);
      new AttemptStore(this.db).finish(id,at);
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

  reuse(acquisitionId: string, transferId: string, fileIds: readonly string[], writer:number) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (!this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Not a reuse operation");
      const files = new Set([...this.reuseFiles(members).values()].flat().map(file => file.id));
      equalCoverage([...files],fileIds);
      // One seed-only registration per writer. Scope its order to inventory
      // file keys rather than the torrent client's numeric record IDs.
      new InventoryStore(this.db).recordSeed(transferId,writer,"acquisition:"+acquisitionId,at,
        [...files].map(id => ({key:"file:"+id,id,mayArriveLater:false})),acquisitionId);
      new AttemptStore(this.db).finish(acquisitionId,at);
      this.record(members,"reused",transferId,at);
    });
  }
}
