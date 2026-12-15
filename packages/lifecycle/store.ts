import type { Database } from "bun:sqlite";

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
  acquisitionId: string; transferId: string; versionId: string;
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
      SELECT i.evicted,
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
    this.transaction(at => {
      const ids = input.items.map(item => item.id);
      equalCoverage(ids, ids);
      if (this.row("SELECT 1 FROM lifecycle_demands WHERE id=?", input.id)) throw new Error("Request ID already used");
      this.db.run("INSERT INTO lifecycle_works(id,family) VALUES(?,?) ON CONFLICT(id) DO NOTHING", [input.workId,input.family]);
      if (!this.row("SELECT 1 FROM lifecycle_works WHERE id=? AND family=?", input.workId,input.family))
        throw new Error("Work identity conflict");
      for (const item of input.items) {
        const result = this.db.run(`INSERT INTO lifecycle_items(id,work_id,format,policy_key) VALUES(?,?,?,?)
          ON CONFLICT(id) DO UPDATE SET evicted=0 WHERE work_id=excluded.work_id AND format=excluded.format
          AND policy_key=excluded.policy_key`, [item.id,input.workId,item.format,item.policyKey]);
        if (!result.changes) throw new Error("Item identity conflict");
        this.db.run("INSERT INTO lifecycle_demands(id,item_id,source,user_id,created_at) VALUES(?,?,'direct',?,?)",
          [input.id,item.id,input.userId,at]);
      }
      this.record(ids, "requested", input.id, at);
    });
  }

  withdraw(requestId: string, userId: number) {
    this.transaction(at => {
      const ids = this.ids(`UPDATE lifecycle_demands SET withdrawn_at=? WHERE id=? AND user_id=?
        AND withdrawn_at IS NULL RETURNING item_id AS id`, at,requestId,userId);
      if (!ids.length) throw new Error("No active request for this user");
      this.record(ids,"withdrawn",requestId,at);
      for (const id of ids) {
        if (this.item(id).claims) continue;
        const attempts = this.ids(`SELECT a.id FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items ai
          ON ai.acquisition_id=a.id WHERE ai.item_id=? AND a.status='open'`,id);
        for (const attempt of attempts) {
          const members = this.members(attempt);
          if (members.some(member => this.wanted(member))) continue;
          this.db.run(`DELETE FROM lifecycle_publications WHERE status='staged' AND version_id IN
            (SELECT id FROM lifecycle_versions WHERE acquisition_id=?)`, [attempt]);
          this.db.run("UPDATE lifecycle_acquisitions SET status='cancelled',finished_at=? WHERE id=?", [at,attempt]);
          this.record(members,"cancelled",attempt,at);
        }
      }
    });
  }
  private wanted(id: string) {
    const state = this.item(id);
    return state.claims > 0 && !state.evicted;
  }
  private members(id: string) {
    return this.ids("SELECT item_id AS id FROM lifecycle_acquisition_items WHERE acquisition_id=?",id);
  }
  private open(id: string, transferId?: string) {
    const members = this.members(id);
    if (this.status(id) !== "open" || !members.some(member => this.wanted(member)))
      throw new Error("Acquisition is no longer active");
    if (transferId !== undefined && !this.row(`SELECT 1 FROM lifecycle_acquisition_transfers
      WHERE acquisition_id=? AND transfer_id=?`,id,transferId)) throw new Error("Unrelated transfer");
    return members;
  }

  begin(input: Attempt) {
    this.transaction(at => {
      equalCoverage(input.itemIds,input.itemIds);
      this.db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES(?,?,'open',?)",
        [input.id,input.reason,at]);
      for (const id of input.itemIds) {
        const item = this.item(id);
        if (!item.claims || item.evicted || (input.reason === "initial" && item.active) ||
            ((input.reason === "upgrade" || input.reason === "reuse") && !item.active))
          throw new Error("Acquisition conflicts with current demand or availability");
        if (input.reason !== "reuse" && this.row(`SELECT 1 FROM lifecycle_acquisition_items ai
          JOIN lifecycle_acquisitions a ON ai.acquisition_id=a.id
          WHERE ai.item_id=? AND a.status='open' AND a.reason!='reuse'`,id))
          throw new Error("An acquisition already owns this item");
        this.db.run("INSERT INTO lifecycle_acquisition_items VALUES(?,?)",[input.id,id]);
      }
      this.record(input.itemIds,input.reason,input.id,at);
    });
  }
  attach({ acquisitionId, release, transfer }: Attachment) {
    this.transaction(at => {
      const members = this.open(acquisitionId);
      this.db.run("INSERT INTO lifecycle_releases VALUES(?,?,?) ON CONFLICT(id) DO NOTHING",
        [release.id,release.provider,release.externalId]);
      if (!this.row("SELECT 1 FROM lifecycle_releases WHERE id=? AND provider=? AND external_id=?",
        release.id,release.provider,release.externalId)) throw new Error("Release identity conflict");
      this.db.run("INSERT INTO lifecycle_transfers VALUES(?,?,?) ON CONFLICT(id) DO NOTHING",
        [transfer.id,transfer.clientId,transfer.nativeId]);
      if (!this.row("SELECT 1 FROM lifecycle_transfers WHERE id=? AND client_id=? AND native_id=?",
        transfer.id,transfer.clientId,transfer.nativeId)) throw new Error("Transfer identity conflict");
      this.db.run("INSERT INTO lifecycle_acquisition_releases VALUES(?,?) ON CONFLICT DO NOTHING",[acquisitionId,release.id]);
      const added = this.db.run("INSERT INTO lifecycle_acquisition_transfers VALUES(?,?) ON CONFLICT DO NOTHING",
        [acquisitionId,transfer.id]);
      if (added.changes) this.record(members,"attached",transfer.id,at);
    });
  }
  stage({ acquisitionId, transferId, versionId, items }: Stage) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Reuse cannot publish");
      equalCoverage(members,items.map(item => item.itemId));
      this.db.run("INSERT INTO lifecycle_versions VALUES(?,?,?)",[versionId,acquisitionId,at]);
      for (const { itemId, files } of items) {
        if (!files.length) throw new Error("Missing item files");
        this.db.run("INSERT INTO lifecycle_version_items VALUES(?,?)",[versionId,itemId]);
        for (const [sequence,file] of files.entries()) {
          this.db.run("INSERT INTO lifecycle_files VALUES(?,?,?) ON CONFLICT(id) DO NOTHING",[file.id,file.path,file.sizeBytes]);
          if (!this.row("SELECT 1 FROM lifecycle_files WHERE id=? AND path=? AND size_bytes=?",file.id,file.path,file.sizeBytes))
            throw new Error("File identity conflict");
          this.db.run("INSERT INTO lifecycle_transfer_files VALUES(?,?) ON CONFLICT DO NOTHING",[transferId,file.id]);
          this.db.run("INSERT INTO lifecycle_version_files VALUES(?,?,?,?)",[versionId,itemId,file.id,sequence]);
          this.db.run("INSERT INTO lifecycle_file_sources VALUES(?,?,?,?)",[versionId,itemId,file.id,acquisitionId]);
        }
        this.db.run("INSERT INTO lifecycle_publications VALUES(?,?,'staged')",[itemId,versionId]);
      }
      this.record(members,"staged",versionId,at);
    });
  }
  activate(versionId: string, verifiedItems: readonly string[]) {
    this.transaction(at => {
      const id = this.row("SELECT acquisition_id FROM lifecycle_versions WHERE id=?",versionId)?.acquisition_id;
      if (typeof id !== "string") throw new Error("Unknown acquisition version");
      const members = this.open(id);
      equalCoverage(members,verifiedItems);
      equalCoverage(members,this.ids("SELECT item_id AS id FROM lifecycle_publications WHERE version_id=? AND status='staged'",versionId));
      for (const item of members) {
        if (!this.wanted(item)) continue;
        this.db.run(`INSERT INTO lifecycle_publications VALUES(?,?,'active')
          ON CONFLICT(item_id,status) DO UPDATE SET version_id=excluded.version_id`,[item,versionId]);
        this.record([item],"activated",versionId,at);
      }
      this.db.run("DELETE FROM lifecycle_publications WHERE version_id=? AND status='staged'",[versionId]);
      this.db.run("UPDATE lifecycle_acquisitions SET status='finished',finished_at=? WHERE id=?",[at,id]);
    });
  }
  reuse(acquisitionId: string, transferId: string, fileIds: readonly string[]) {
    this.transaction(at => {
      const members = this.open(acquisitionId,transferId);
      if (!this.row("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'",acquisitionId))
        throw new Error("Not a reuse operation");
      const files = new Set<string>();
      for (const member of members) {
        if (!this.wanted(member)) throw new Error("Reuse demand changed");
        const current = this.ids(`SELECT f.file_id AS id FROM lifecycle_publications p
          JOIN lifecycle_version_files f USING(version_id,item_id) WHERE item_id=? AND status='active'`,member);
        if (!current.length) throw new Error("Missing active files");
        for (const file of current) files.add(file);
      }
      equalCoverage([...files],fileIds);
      for (const file of files) this.db.run("INSERT INTO lifecycle_transfer_files VALUES(?,?) ON CONFLICT DO NOTHING",[transferId,file]);
      this.db.run("UPDATE lifecycle_acquisitions SET status='finished',finished_at=? WHERE id=?",[at,acquisitionId]);
      this.record(members,"reused",transferId,at);
    });
  }
}
