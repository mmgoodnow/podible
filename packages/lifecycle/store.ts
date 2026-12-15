import type { Database } from "bun:sqlite";
import { DemandStore } from "./demand";
import { AttemptStore, reservationManifest } from "./attempts";
import { consumerManifest, InventoryStore, sourcePairs, versionContributions } from "./inventory";
import { fileManifest, retainedVersionFiles, VersionStore } from "./versions";
import { ReleaseStore } from "./releases";
export { ReleaseStore };
export { consumerManifest, provenConsumers } from "./inventory";
export { attemptDemand, transferClaims, reservationManifest, type Authority } from "./attempts";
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

// The first part retains the original acquisition and singleton layout.
const contributor = (version: string, parent: string, index: number) =>
  index === 0 ? parent : `item-part:${index}:${version}`;
const sourcePair = (parent:string, transferId:string, releaseId:string) =>
  JSON.stringify([parent,transferId,releaseId]);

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
  private transaction(fn: (at: string) => void) {
    this.db.transaction(() => fn(this.now())).immediate();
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
  status(id: string) {
    const status = this.row("SELECT status FROM lifecycle_acquisitions WHERE id=?", id)?.status;
    if (typeof status !== "string") throw new Error("Unknown acquisition");
    return status;
  }

  request(input: Request) {
    new DemandStore(this.db).request({ ...input, source: "direct" }, this.now());
  }

  withdraw(requestId: string, userId: number) {
    this.transaction(at => {
      const ids = new DemandStore(this.db).withdraw(requestId,userId,at);
      if (!ids.length) throw new Error("No active request for this user");
      const attempts = new AttemptStore(this.db);
      for (const attempt of attempts.abandonedBy(requestId)) {
        // A staged binding may already exist outside SQLite. Its current
        // writer owns reconciliation even after the last request leaves.
        if (this.row(`SELECT 1 FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
          WHERE v.acquisition_id=? AND p.status='staged' AND p.scope IS NULL`,attempt)) continue;
        attempts.finish(attempt,at,"cancelled");
      }
    });
  }
  assertStaged(id: string, versionId: string) {
    if (this.status(id) !== "open" ||
        !this.row("SELECT 1 FROM lifecycle_versions WHERE id=? AND acquisition_id=?",versionId,id) ||
        this.row("SELECT 1 FROM lifecycle_publications WHERE version_id=? AND status='active'",versionId))
      throw new Error("Publication no longer staged");
    equalCoverage(this.members(id),this.ids(
      "SELECT item_id AS id FROM lifecycle_publications WHERE status='staged' AND scope IS NULL AND version_id=?",versionId));
  }
  cancelStaged(id: string, versionId: string) {
    this.transaction(at => {
      const attempts = new AttemptStore(this.db);
      this.assertStaged(id,versionId);
      if (attempts.wanted(id).length) throw new Error("Publication cancellation no longer authorized");
      this.db.run("DELETE FROM lifecycle_publications WHERE status='staged' AND scope IS NULL AND version_id=?",[versionId]);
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
  attach({ acquisitionId, release, transfer }: Attachment) {
    this.transaction(at => {
      this.open(acquisitionId);
      const releases = new ReleaseStore(this.db);
      releases.register(release);
      const inventory = new InventoryStore(this.db);
      inventory.register(transfer);
      releases.attach(acquisitionId,release.id);
      inventory.attach(acquisitionId,transfer.id,at);
      // The independent membership links cannot distinguish (A,B) from
      // (A,C). Record the actual pairing without advancing the choice cursor.
      this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT m.item_id,'source-pair',?2,?3 FROM lifecycle_acquisition_items m
        WHERE m.acquisition_id=?1 AND m.reserved=1 AND NOT EXISTS (
          SELECT 1 FROM lifecycle_events e WHERE e.item_id=m.item_id AND e.event='source-pair' AND e.reference=?2
        )`,[acquisitionId,sourcePair(acquisitionId,transfer.id,release.id),at]);
    });
  }

  private assertSourcePair(parent:string, transferId:string, releaseId:string, singleton:boolean) {
    if (this.row(`SELECT 1 FROM (${sourcePairs}) WHERE acquisition_id=? AND transfer_id=? AND release_id=?`,
      parent,transferId,releaseId)) return;
    // In-flight singleton jobs may predate pairing evidence. Require the
    // recorded selection, or the sole possible pair for a legacy job.
    if (singleton && !this.row(`SELECT 1 FROM lifecycle_acquisition_items m JOIN lifecycle_events e USING(item_id)
      WHERE m.acquisition_id=?1 AND e.event='source-pair' AND e.reference ->> '$[0]'=?1`,parent)) {
      const choice = this.lastDecision(parent);
      if (choice?.event === "candidate-selected") {
        const ref = JSON.parse(choice.reference);
        if (ref.releaseId === releaseId && ref.transferId === transferId) return;
      } else if (!choice && !this.row(`SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=?1 AND transfer_id<>?2
        UNION ALL SELECT 1 FROM lifecycle_acquisition_releases WHERE acquisition_id=?1 AND release_id<>?3`,
        parent,transferId,releaseId)) return;
    }
    throw new Error("Unrelated staged source");
  }

  decision(acquisitionId: string, choice: {
    releaseId: string; transferId: string; cursor: string; reason?: string; action?: "next" | "stop";
    rankingId?: string; position?: number;
  }) {
    this.transaction(at => {
      this.open(acquisitionId);
      new AttemptStore(this.db).decision(acquisitionId,choice,at);
    });
  }

  // Releases and transfers are independently many-to-many. Their separate
  // presence in an attempt cannot prove which two were selected together.
  lastDecision(acquisitionId: string) {
    return new AttemptStore(this.db).decisions(acquisitionId).at(-1);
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
      const owners = new Map<string,string>();
      const attempts = new AttemptStore(this.db);
      const releases = new ReleaseStore(this.db);
      for (const [index,part] of parts.entries()) {
        this.assertSourcePair(acquisitionId,part.transferId,part.releaseId,parts.length === 1);
        const id = contributor(versionId,acquisitionId,index);
        for (const file of part.fileIds) owners.set(file,id);
        if (!index) continue;
        const itemIds = items.filter(item => item.files.some(file => owners.get(file.id) === id)).map(item => item.itemId);
        attempts.start({id,reason:"item-part",createdAt:at,itemIds});
        releases.attach(id,part.releaseId);
        inventory.attach(id,part.transferId,at);
        attempts.finish(id,at);
      }
      for (const { files } of items) for (const file of files) inventory.claim(file);
      versions.record({ id: versionId, acquisitionId, createdAt: at, items: items.map(({ itemId, files }) =>
        ({ itemId, files: files.map(({ id }, sequence) => ({ id, sequence, sourceId:owners.get(id)! })) })) });
      for (const item of members) versions.stage(item,versionId);
      for (const [index,part] of parts.entries())
        inventory.source(versionId,contributor(versionId,acquisitionId,index),part.transferId,part.releaseId);
      this.record(members,"staged",versionId,at);
    });
  }

  // Start with the files, not just the surviving origins. A lost contribution
  // must never make a multipart version look like a healthy singleton.
  versionSources(version: string, parent: string) {
    type Origin = { key:string; infoHash:string; transferId:string; clientId:string };
    const rows = this.db.query<Origin & { owner:string; file:string; valid:number },[string,string]>(`
      SELECT owner,file,key,infoHash,transferId,clientId,valid FROM (${versionContributions})
      WHERE versionId=?1 AND parent=?2 ORDER BY file`).all(version,parent);
    const origins = new Map<string,{source:Origin; files:Set<string>}>();
    for (const {owner,file,valid,...source} of rows) {
      if (!valid) throw new Error("Missing or ambiguous staged source");
      const part = origins.get(owner) ?? {source,files:new Set<string>()};
      part.files.add(file);
      origins.set(owner,part);
    }
    // A forward join cannot detect an extra origin with no files, or an
    // item with no remaining file rows. Check the reverse edges as well.
    if (!origins.size || !this.row(`SELECT 1 FROM lifecycle_versions v
      WHERE v.id=?1 AND v.acquisition_id=?2 AND v.file_manifest=${fileManifest}
        AND (SELECT count(*) FROM lifecycle_version_transfers WHERE version_id=v.id)=?3
        AND (SELECT count(*) FROM lifecycle_version_releases WHERE version_id=v.id)=?3
        AND (SELECT count(*) FROM lifecycle_version_files WHERE version_id=v.id)=?4
        AND (SELECT count(*) FROM lifecycle_file_sources WHERE version_id=v.id)=?4
        AND NOT EXISTS (
          SELECT 1 FROM lifecycle_version_transfers o
          JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
          JOIN lifecycle_transfers t ON t.id=o.transfer_id
          WHERE o.version_id=v.id AND (
            a.reservation_manifest IS NOT ${reservationManifest}
            OR (?3>1 AND t.consumer_manifest IS NOT ${consumerManifest})
            OR a.reservation_manifest IS NOT (
              SELECT json_group_array(DISTINCT s.item_id ORDER BY s.item_id) FROM lifecycle_file_sources s
              WHERE s.version_id=v.id AND (a.id=?2 OR s.acquisition_id=a.id))
          )
        )`,version,parent,origins.size,rows.length))
      throw new Error("Missing or ambiguous staged source");
    return Array.from({length:origins.size},(_,index) => {
      const part = origins.get(contributor(version,parent,index));
      if (!part) throw new Error("Missing or ambiguous staged source");
      this.assertSourcePair(parent,part.source.transferId,part.source.key,origins.size === 1);
      return {source:part.source,fileIds:[...part.files]};
    });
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
      this.versionSources(versionId,id);
      new VersionStore(this.db).promote(versionId,members,wanted);
      this.record(wanted,"activated",versionId,at);
      new AttemptStore(this.db).finish(id,at);
    });
  }
  reuse(acquisitionId: string, transferId: string, fileIds: readonly string[]) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (!this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Not a reuse operation");
      const files = new Set<string>();
      // A partial withdrawal does not shrink the torrent's required file set.
      const current = this.db.query<{item_id:string;id:string},[string]>(`SELECT f.item_id,f.id
        FROM lifecycle_publications p JOIN (${retainedVersionFiles}) f USING(version_id,item_id)
        WHERE status='active'`).all(JSON.stringify(members));
      if (new Set(current.map(row => row.item_id)).size !== members.length) throw new Error("Missing active files");
      for (const file of current) files.add(file.id);
      equalCoverage([...files],fileIds);
      const inventory = new InventoryStore(this.db);
      for (const file of files) inventory.seed(acquisitionId,transferId,file);
      new AttemptStore(this.db).finish(acquisitionId,at);
      this.record(members,"reused",transferId,at);
    });
  }
}
