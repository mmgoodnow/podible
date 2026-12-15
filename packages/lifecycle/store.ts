import type { Database } from "bun:sqlite";
import { decisionEvents, decisionOwner } from "./schema";
import { DemandStore } from "./demand";
import { AttemptStore } from "./attempts";
import { InventoryStore } from "./inventory";
import { retainedVersionFiles, VersionStore } from "./versions";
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
  items: readonly { itemId: string; files: readonly { id: string; path: string; sizeBytes: number }[] }[];
};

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
    });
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
    return this.db.query<{ event: string; cursor: string },[string]>(`
      SELECT event,reference ->> '$.cursor' AS cursor FROM lifecycle_events
      WHERE item_id=(SELECT item_id FROM lifecycle_acquisition_items
        WHERE acquisition_id=?1 AND reserved=1 LIMIT 1)
        AND ${decisionEvents} AND (${decisionOwner})=?1
      ORDER BY sequence DESC LIMIT 1`).get(acquisitionId);
  }

  exhausted(acquisitionId: string) {
    this.transaction(at => {
      this.record(this.open(acquisitionId),"exhausted",acquisitionId,at);
      new AttemptStore(this.db).finish(acquisitionId,at);
    });
  }
  stage({ acquisitionId, transferId, releaseId, versionId, items }: Stage) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Reuse cannot publish");
      equalCoverage(members,items.map(item => item.itemId));
      const inventory = new InventoryStore(this.db);
      const versions = new VersionStore(this.db);
      for (const { files } of items) {
        for (const file of files) {
          inventory.claim(file);
        }
      }
      versions.record({ id: versionId, acquisitionId, createdAt: at, items: items.map(({ itemId, files }) =>
        ({ itemId, files: files.map(({ id }, sequence) => ({ id, sequence })) })) });
      for (const item of members) versions.stage(item,versionId);
      inventory.source(versionId,acquisitionId,transferId,releaseId);
      this.record(members,"staged",versionId,at);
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
