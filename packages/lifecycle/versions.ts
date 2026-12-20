import type { Database } from "bun:sqlite";
import { AttemptStore, attemptScope } from "./attempts";
import { fingerprint } from "./rankings";

export function equalCoverage(expected: readonly string[], actual: readonly string[]) {
  const ids = new Set(actual);
  if (!ids.size || ids.size !== actual.length || ids.size !== expected.length ||
      expected.some(id => !ids.delete(id))) throw Error("Incomplete or ambiguous item coverage");
}

type FileRef = { id: string; sequence: number; sourceId?: string | null; part?: number };
type Coverage = { itemId: string; files: readonly FileRef[] };

// A missing file may be invalidated for one selection only when every file
// is selected there and no other active or staged publication uses it.
export function publicationFileUse(db: Database, fileIds: readonly string[],
  selections: readonly { item:string; version:string }[]) {
  if (!fileIds.length || !selections.length) return "unselected";
  const rows = db.query<{ selected:number|null; shared:number|null },[string,string]>(`
    WITH requested AS (SELECT value FROM json_each(?1)), owned AS (
      SELECT value ->> '$.item' AS item_id,value ->> '$.version' AS version_id FROM json_each(?2)
    )
    SELECT max(p.status='active' AND o.item_id IS NOT NULL) AS selected,
      max(b.version_id IS NOT NULL OR p.status='staged' OR
        (p.status='active' AND o.item_id IS NULL)) AS shared
    FROM requested LEFT JOIN lifecycle_version_files f ON f.file_id=requested.value
    LEFT JOIN lifecycle_publications p USING(version_id,item_id)
    LEFT JOIN lifecycle_publication_intents b ON b.version_id=f.version_id
    LEFT JOIN owned o ON o.item_id=p.item_id AND o.version_id=p.version_id
    GROUP BY requested.value`).all(JSON.stringify(fileIds),JSON.stringify(selections));
  if (rows.some(row => !row.selected)) return "unselected";
  return rows.some(row => row.shared) ? "shared" : "exclusive";
}

// Evidence of the entire recorded set, never a second source of file links.
// An inner join on the surviving files cannot detect a missing final part.
// Resolve the inventory ID rather than copying the membership ID. This
// keeps existing seals stable but invalidates a dangling file reference.
export const fileManifest = `(SELECT json_group_array(json_array(i.item_id,inventory.id,f.sequence,
    CASE WHEN s.part>0 THEN json_array(s.acquisition_id,s.part) ELSE s.acquisition_id END)
    ORDER BY i.item_id,f.sequence,f.file_id)
  FROM lifecycle_version_items i LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
  LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
  LEFT JOIN lifecycle_files inventory ON inventory.id=f.file_id WHERE i.version_id=v.id)`;

// Check the entire recorded version once, before filtering by the wanted
// items or candidate sizes. A surviving part cannot certify a damaged pack.
export const retainedVersionFiles = `
  WITH wanted(item_id) AS (SELECT value FROM json_each(?1)),
  intact AS MATERIALIZED (
    SELECT v.id FROM lifecycle_versions v WHERE v.id IN (
      SELECT version_id FROM lifecycle_version_items WHERE item_id IN wanted
    ) AND v.file_manifest=${fileManifest}
  )
  SELECT m.version_id,m.item_id,m.sequence,f.id,f.path,f.size_bytes FROM intact v
  JOIN lifecycle_version_files m ON m.version_id=v.id
  JOIN lifecycle_files f ON f.id=m.file_id WHERE m.item_id IN wanted`;

// Older installations may lack a seal. Never turn their surviving links
// into proof, and never accept a known mismatch as a smaller version.
export function assertVersionMembership(db: Database, version: string) {
  if (db.query(`SELECT 1 FROM lifecycle_versions v WHERE id=? AND file_manifest IS NOT NULL
    AND file_manifest<>${fileManifest}`).get(version)) throw new Error("Incomplete version membership");
}

export const lostVersionFiles = `(SELECT m.version_id,m.item_id FROM lifecycle_version_files m
  JOIN lifecycle_events e ON e.item_id=m.item_id AND e.event='content-lost' AND e.reference=m.file_id)`;

export class IncompletePublication extends Error {
  constructor(readonly scope: string) {
    super("Incomplete staged publication: " + scope);
  }
}

// Called inside the same transaction as the catalog facts or workflow change.
export class VersionStore {
  constructor(private db: Database) {
    if (!db.inTransaction) throw new Error("Version writes require a transaction");
  }

  ensureScope(scope: string) {
    this.db.run("INSERT INTO lifecycle_publication_scopes(id) VALUES(?) ON CONFLICT DO NOTHING",[scope]);
  }

  // Revision 38 staged members without a publication scope. Preserve their
  // exact membership; promotion checks the files again.
  adoptStaged(owner:string,version:string,at:string) {
    const scope = attemptScope(owner);
    this.ensureScope(scope);
    this.db.run(`INSERT INTO lifecycle_publication_intents
      (scope,expected_revision,created_at,version_id,item_count,publisher_id)
      SELECT ?,0,?,?,count(*),? FROM lifecycle_publications
      WHERE version_id=? AND status='staged' AND scope IS NULL`,[scope,at,version,owner,version]);
    this.db.run("UPDATE lifecycle_publications SET scope=? WHERE version_id=? AND status='staged' AND scope IS NULL",[scope,version]);
  }

  // A one-shot destination belongs to this attempt, not to a permanent library view.
  close(scope:string,version:string) {
    this.clear(scope,version);
    this.db.run("DELETE FROM lifecycle_publication_scopes WHERE id=?",[scope]);
  }

  // Omitted coverage resumes the committed selection. Only an explicit
  // selection can conflict with it; never infer a replay from all version files.
  isPublicationReplay(scope:string, version:string, items:readonly string[]|undefined, publisher:string|null, expectedRevision?:number) {
    const prior = VersionStore.batch(this.db,scope,version);
    if (!prior) return false;
    if (publisher !== null && prior.publisher !== publisher) throw Error("Another publication is pending");
    if (expectedRevision !== undefined && prior.revision !== expectedRevision)
      throw Error("Publication revision conflicts with staged intent");
    if (items !== undefined) equalCoverage(prior.items,items);
    assertVersionMembership(this.db,version);
    return true;
  }

  // One fence per independently publishable group, not per file. A stale
  // worker must not promote even part of a group after eviction or repair.
  begin(scope: string, revision: number, at: string, version: string, items: readonly string[], publisher: string | null = null,
    expectedRevision?:number) {
    if (this.isPublicationReplay(scope,version,items,publisher,expectedRevision)) return;
    if (expectedRevision !== undefined && revision !== expectedRevision)
      throw Error("Selection changed during publication");
    if (!items.length) throw new Error("Missing publication coverage");
    assertVersionMembership(this.db,version);
    if (!this.db.run(`INSERT INTO lifecycle_publication_intents
      SELECT id,revision,?,?,?,? FROM lifecycle_publication_scopes WHERE id=? AND revision=?`,
      [at,version,items.length,publisher,scope,revision]).changes) throw new Error("Stale publication revision");
    for (const item of items) this.stageItem(item,version,scope);
    this.recordPin(this.incumbents(scope,revision,version,publisher),at);
  }

  // Before revision 56, attempt publications recorded the stage and every
  // activation, but not the comparison digest. Never bless a new incumbent
  // observed during conversion, or overwrite a prior (possibly stale) pin.
  migrateAttemptPin(owner:string,version:string,at:string) {
    if (!this.db.query("SELECT 1 FROM lifecycle_installation WHERE revision BETWEEN 38 AND 55").get())
      throw Error("Publication pins can only be migrated during upgrade");
    const scope = attemptScope(owner);
    const pin = this.incumbents(scope,0,version,owner);
    if (this.db.query("SELECT 1 FROM lifecycle_events WHERE event=? LIMIT 1").get(pin.event)) return;
    const history = this.db.query<{active:string|null;changed:number},[string,string]>(`
      SELECT (SELECT reference FROM lifecycle_events WHERE item_id=?1 AND event='activated'
        AND sequence<s.sequence ORDER BY sequence DESC LIMIT 1) AS active,
        EXISTS(SELECT 1 FROM lifecycle_events WHERE item_id=?1 AND event IN ('activated','content-lost')
          AND sequence>s.sequence) AS changed
      FROM lifecycle_events s WHERE s.item_id=?1 AND s.event='staged' AND s.reference=?2 LIMIT 2`);
    for (const {id,active} of pin.rows) {
      const rows = history.all(id,version);
      if (rows.length!==1 || rows[0]!.changed || rows[0]!.active!==active)
        throw new IncompletePublication(scope);
    }
    this.recordPin(pin,at);
  }

  // Revision 38 screen workers persisted the comparison in their selection
  // evidence rather than the publication log. Never renew an existing fence.
  migrateDestinationPin(scope:string, version:string, publisher:string, revision:number,
    expected:ReadonlyMap<string,string|null>, at:string) {
    if (!this.db.query("SELECT 1 FROM lifecycle_installation WHERE revision=38").get())
      throw Error("Unexpected publication migration");
    const batch = VersionStore.batch(this.db,scope,version);
    const pin = this.incumbents(scope,revision,version,publisher);
    if (this.db.query("SELECT 1 FROM lifecycle_events WHERE event=?").get(pin.event)) return;
    if (batch?.revision!==revision || batch.publisher!==publisher || expected.size!==pin.rows.length ||
        pin.rows.some(row=>expected.get(row.id)!==row.active || row.active===version))
      throw new IncompletePublication(scope);
    if (!this.db.query(`SELECT 1 FROM lifecycle_versions v
      WHERE v.id=? AND v.acquisition_id=? AND v.file_manifest=${fileManifest}`).get(version,publisher))
      throw new IncompletePublication(scope);
    this.recordPin(pin,at);
  }

  // A fully promoted batch only needs acknowledgement, never a new grant.
  requireRecoverablePublication(scope:string,version:string) {
    const batch = VersionStore.batch(this.db,scope,version);
    const current = this.db.query<{revision:number},[string]>(
      "SELECT revision FROM lifecycle_publication_scopes WHERE id=?").get(scope);
    if (batch && current) {
      if (current.revision===batch.revision+1 && this.recovery(scope,version)==="verify") return;
      if (current.revision===batch.revision &&
          this.matchesPin(this.incumbents(scope,batch.revision,version,batch.publisher))) return;
    }
    throw Error("Cannot prove the staged incumbent for "+scope+
      ". Finish or abort this publication with the previous worker, then retry the upgrade on a fresh backup.");
  }

  private matchesPin(pin:{anchor:string;event:string;reference:string}) {
    return this.db.query<{reference:string},[string,string]>(
      "SELECT reference FROM lifecycle_events WHERE item_id=? AND event=? ORDER BY sequence DESC LIMIT 1")
      .get(pin.anchor,pin.event)?.reference===pin.reference;
  }

  private recordPin(pin:{anchor:string;event:string;reference:string},at:string) {
    this.db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,?,?,?)",
      [pin.anchor,pin.event,pin.reference,at]);
  }

  // Revision alone cannot detect changes made by another scope or a lost
  // incumbent. Pin before publisher I/O; retries must not renew this proof.
  private incumbents(scope:string, revision:number, version:string, publisher:string|null) {
    const rows = this.db.query<{id:string;active:string|null},[string]>(`
      SELECT s.item_id AS id,p.version_id AS active FROM lifecycle_publications s
      LEFT JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.status='active'
      WHERE s.scope=? ORDER BY s.item_id`).all(scope);
    if (!rows.length) throw new IncompletePublication(scope);
    const files = this.db.query(`SELECT m.item_id,m.sequence,m.file_id,f.path,f.size_bytes
      FROM lifecycle_publications p JOIN lifecycle_version_files m USING(version_id,item_id)
      JOIN lifecycle_files f ON f.id=m.file_id WHERE p.scope=?
      ORDER BY m.item_id,m.sequence,m.file_id`).values(scope);
    return {anchor:rows[0]!.id,event:"promotion:"+scope,rows,
      reference:fingerprint([scope,revision,version,publisher,rows,files])};
  }

  deselect(scope:string, revision:number, item:string) {
    if (this.db.query("SELECT 1 FROM lifecycle_publication_intents WHERE scope=?").get(scope))
      throw Error("Another publication is pending");
    const changed = this.advance(scope,revision);
    if (changed.changes) this.unpublish(item);
    return changed;
  }

  advance(scope: string, revision: number) {
    return this.db.run("UPDATE lifecycle_publication_scopes SET revision=revision+1 WHERE id=? AND revision=?",
      [scope,revision]);
  }

  static batch(db:Database, scope: string, version?: string) {
    const intent = db.query<{ version_id:string; expected_revision:number; item_count:number; publisher_id:string|null },[string]>(
      "SELECT version_id,expected_revision,item_count,publisher_id FROM lifecycle_publication_intents WHERE scope=?").get(scope);
    if (!intent) return null;
    if (version !== undefined && intent.version_id !== version) throw new Error("Another publication is pending");
    const rows = db.query<{ item_id:string; version_id:string },[string]>(
      "SELECT item_id,version_id FROM lifecycle_publications WHERE scope=?").all(scope);
    if (rows.length !== intent.item_count || rows.some(row => row.version_id !== intent.version_id))
      throw new IncompletePublication(scope);
    return { scope, version:intent.version_id, revision:intent.expected_revision, items:rows.map(row => row.item_id), publisher:intent.publisher_id };
  }

  recovery(scope: string, version: string) {
    const batch = VersionStore.batch(this.db,scope,version);
    if (!batch) return "gone";
    const selected = this.db.query<{n:number},[string]>(`
      SELECT count(*) AS n FROM lifecycle_publications p JOIN lifecycle_publications active
        ON active.item_id=p.item_id AND active.version_id=p.version_id AND active.status='active'
      WHERE p.scope=?`).get(scope)!.n;
    if (!selected) return "abort";
    if (selected !== batch.items.length) throw new IncompletePublication(scope);
    return "verify";
  }

  clear(scope: string, version: string) {
    if (!VersionStore.batch(this.db,scope,version)) return;
    this.db.run("DELETE FROM lifecycle_publications WHERE scope=?",[scope]);
    this.db.run("DELETE FROM lifecycle_publication_intents WHERE scope=?",[scope]);
  }

  // All acquisition destinations commit under the caller's write lock. A
  // withdrawal can narrow demand, never the approved inventory or its seal.
  promote(input: {
    version:string; wanted:readonly string[]; verified:readonly string[];
    quality:"initial"|"replacement"|"denied";
    fence:{scope:string;revision:number}; partial?:boolean; finishAt?:string;
    expected?:readonly {id:string;active:string|null}[];
  }) {
    if (!this.db.inTransaction) throw Error("Promotion requires a transaction");
    const {version,wanted,verified,quality,fence,expected} = input;
    const batch = VersionStore.batch(this.db,fence.scope,version);
    if (batch?.revision !== fence.revision) throw Error("Scope changed during publication");
    const {publisher,items:ids} = batch;
    const pin = this.incumbents(fence.scope,fence.revision,version,publisher);
    const members = pin.rows;
    if (!Array.isArray(verified)) throw Error("Missing publisher verification");
    equalCoverage(wanted,verified);
    if (!input.partial) equalCoverage(ids,verified);
    else if (verified.some(id=>!ids.includes(id))) throw Error("Incomplete or ambiguous item coverage");
    if (!this.db.query(`SELECT 1 FROM lifecycle_versions v WHERE id=? AND file_manifest=${fileManifest}`).get(version))
      throw Error("Incomplete version membership");
    if (expected) {
      equalCoverage(ids,expected.map(row=>row.id));
      if (expected.some(row=>members.find(m=>m.id===row.id)?.active!==row.active)) return null;
    }
    if (!this.matchesPin(pin)) throw Error("Selection changed during publication");
    if (quality!=="replacement" && (quality!=="initial" || members.some(row=>row.active && row.active!==version)))
      return null;
    if (publisher && !this.db.query(`SELECT 1 FROM lifecycle_acquisitions a WHERE a.id=? AND a.status<>'cancelled'
      AND NOT EXISTS (SELECT 1 FROM json_each(?) i WHERE NOT EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items m WHERE m.acquisition_id=a.id AND m.item_id=i.value))`)
      .get(publisher,JSON.stringify(verified))) throw Error("Missing publication authority");
    if (!this.advance(fence.scope,fence.revision).changes) throw Error("Scope changed during publication");
    const first = verified.filter(item=>this.publishItem(item,version,publisher));
    if (input.finishAt && publisher) {
      const {finishAt} = input;
      this.close(attemptScope(publisher),version);
      for (const item of verified) this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        VALUES(?,'activated',?,?)`,[item,version,finishAt]);
      new AttemptStore(this.db).finish(publisher,finishAt);
    }
    return first;
  }

  record(input: { id: string; acquisitionId: string | null; createdAt: string; items: readonly Coverage[] }) {
    if (!input.items.length) throw new Error("Version needs item coverage");
    // A verified pack can contain more than the original search batch.
    // Record what the attempt supplied without inventing new demand.
    if (input.acquisitionId !== null)
      new AttemptStore(this.db).cover(input.acquisitionId,input.items.map(item => item.itemId),"evidence");
    this.db.run("INSERT INTO lifecycle_versions(id,acquisition_id,created_at) VALUES(?,?,?)",[input.id,input.acquisitionId,input.createdAt]);
    for (const { itemId, files } of input.items) {
      this.db.run("INSERT INTO lifecycle_version_items VALUES(?,?)",[input.id,itemId]);
      this.link(input.id,itemId,files,input.acquisitionId);
    }
    this.seal(input.id);
  }

  private seal(version: string) {
    this.db.run(`UPDATE lifecycle_versions AS v SET file_manifest=${fileManifest} WHERE id=?`,[version]);
  }

  private link(version: string, item: string, files: readonly FileRef[], acquisition: string | null) {
    for (const file of files) {
      this.db.run("INSERT INTO lifecycle_version_files VALUES(?,?,?,?)",[version,item,file.id,file.sequence]);
      const source = file.sourceId === undefined ? acquisition : file.sourceId;
      if (source !== null)
        this.db.run("INSERT INTO lifecycle_file_sources VALUES(?,?,?,?,?)",[version,item,file.id,source,file.part ?? 0]);
    }
  }

  // Keep untouched files and their provenance in place. A shared version
  // cannot be edited underneath another publication.
  spliceFiles(version: string, item: string, at: number, removed: readonly string[],
    added: readonly Omit<FileRef, "sequence">[]) {
    const coverage = this.db.query<{size:number},[string,string]>(`
      SELECT count(f.file_id) AS size FROM lifecycle_version_items i
      LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
      WHERE i.version_id=? GROUP BY i.version_id HAVING MIN(i.item_id=?)`).get(version,item);
    if (!coverage || !Number.isSafeInteger(at) || at < 0 || at + removed.length > coverage.size)
      throw new Error("Unexpected version coverage");
    // Cleanup may discard every survivor of a broken seal, never certify a subset.
    const clearing = !added.length && removed.length === coverage.size;
    if (!clearing) assertVersionMembership(this.db,version);
    if (removed.length && this.db.run(`DELETE FROM lifecycle_version_files AS f
      WHERE version_id=? AND EXISTS (SELECT 1 FROM json_each(?) d
        WHERE d.value=f.file_id AND (? OR f.sequence=?+d.key))`,
      [version,JSON.stringify(removed),Number(clearing),at]).changes !== removed.length)
      throw new Error("Unexpected version component");
    const delta = added.length - removed.length;
    if (delta) this.db.run("UPDATE lifecycle_version_files SET sequence=sequence+? WHERE version_id=? AND sequence>=?",
      [delta,version,at+removed.length]);
    this.link(version,item,added.map((file,i) => ({...file,sequence:at+i})),null);
    this.db.run(`UPDATE lifecycle_versions SET acquisition_id=(
      SELECT CASE WHEN count(*)=count(s.acquisition_id) AND min(s.acquisition_id)=max(s.acquisition_id)
        THEN min(s.acquisition_id) END FROM lifecycle_version_files f
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id) WHERE f.version_id=?1
    ) WHERE id=?1`,[version]);
    this.db.run("UPDATE lifecycle_publications SET publisher_id=NULL WHERE version_id=? AND publisher_id IS NOT NULL",[version]);
    this.seal(version);
  }

  // A second policy on the same work can select an existing version.
  share(version: string, from: string, to: string) {
    this.requireFiles(from,version);
    const verified = this.db.query(`SELECT 1 FROM lifecycle_versions v WHERE id=? AND file_manifest=${fileManifest}`).get(version);
    if (!this.db.query(`SELECT 1 FROM lifecycle_items a JOIN lifecycle_items b USING(work_id,format)
      WHERE a.id=? AND b.id=?`).get(from,to)) throw new Error("Incompatible version items");
    if (!this.db.run("INSERT INTO lifecycle_version_items VALUES(?,?) ON CONFLICT DO NOTHING",[version,to]).changes) return;
    this.db.run(`INSERT INTO lifecycle_version_files SELECT version_id,?,file_id,sequence
      FROM lifecycle_version_files WHERE version_id=? AND item_id=?`,[to,version,from]);
    this.db.run(`INSERT INTO lifecycle_file_sources SELECT version_id,?,file_id,acquisition_id,part
      FROM lifecycle_file_sources WHERE version_id=? AND item_id=?`,[to,version,from]);
    if (verified) this.seal(version);
  }

  coverPolicy(version:string, from:string, to:string, publisher:string) {
    const attempts = new AttemptStore(this.db);
    const sources = this.db.query<{id:string},[string,string,string]>(`
      SELECT acquisition_id AS id FROM lifecycle_file_sources WHERE version_id=? AND item_id=? UNION SELECT ?`)
      .all(version,from,publisher);
    for (const {id} of sources) attempts.cover(id,[to],"evidence");
  }

  sourceChanged(item:string, release:string, failed:boolean) {
    const affected = `SELECT s.version_id FROM lifecycle_file_sources s
      JOIN lifecycle_release_sources r USING(acquisition_id,part) WHERE r.release_id=? AND s.item_id=?`;
    if (failed) this.db.run(`DELETE FROM lifecycle_publications WHERE status='active' AND item_id<>?
      AND version_id IN (SELECT version_id FROM lifecycle_file_sources
        JOIN lifecycle_release_sources USING(acquisition_id,part) WHERE release_id=?)`,[item,release]);
    // Reconsider a failed incumbent or a newly available vacant slot, never an alternate.
    return !!this.db.query(`SELECT 1 FROM (${affected}) s LEFT JOIN lifecycle_publications p
      ON p.item_id=? AND p.status='active'
      WHERE CASE WHEN ? THEN p.version_id=s.version_id ELSE p.version_id IS NULL END LIMIT 1`)
      .get(release,item,item,Number(failed));
  }

  invalidate(selections:readonly {item:string;version:string}[],files:string[],at:string) {
    if (publicationFileUse(this.db,files,selections)!=="exclusive") throw Error("Lost file ownership changed");
    for (const {item,version} of selections) {
      assertVersionMembership(this.db,version);
      if (!this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT item_id,'content-lost',file_id,? FROM lifecycle_version_files
        WHERE item_id=? AND version_id=? AND file_id IN (SELECT value FROM json_each(?))`,
        [at,item,version,JSON.stringify(files)]).changes || !this.unpublish(item,version).changes)
        throw Error("Lost selection changed");
    }
  }

  private requireFiles(item: string, version: string) {
    if (this.db.query(`SELECT 1 FROM ${lostVersionFiles} WHERE version_id=? AND item_id=?`).get(version,item)) throw Error("Version contains confirmed missing content");
    if (!this.db.query("SELECT 1 FROM lifecycle_version_files WHERE version_id=? AND item_id=?").get(version,item))
      throw new Error("Missing item files");
  }

  private stageItem(item: string, version: string, scope: string) {
    this.requireFiles(item,version);
    this.db.run("INSERT INTO lifecycle_publications(item_id,version_id,status,scope) VALUES(?,?,'staged',?)",[item,version,scope]);
  }

  unpublish(item: string, expected: string | null = null) {
    return this.db.run(`DELETE FROM lifecycle_publications WHERE item_id=?1 AND status='active'
      AND (?2 IS NULL OR version_id=?2)`,[item,expected]);
  }

  publish(item: string, version: string | null, publisher: string | null = null, intent:"select"|"refresh" = "select") {
    if (version === null) {
      this.unpublish(item);
      return false;
    }
    assertVersionMembership(this.db,version);
    return this.publishItem(item,version,publisher,intent === "refresh" && publisher === null);
  }

  // Reopening after interrupted cleanup is not a new publication. The old
  // selection may return only into a vacant item with all its files intact.
  restore(rows:readonly {item:string;version:string;publisher?:string|null}[], present:readonly string[],
    fence?:{scope:string;revision:number}) {
    const available = new Set(present);
    const selected = new Set<string>();
    if (new Set(rows.map(row => row.item)).size !== rows.length) throw new Error("Ambiguous restoration");
    if (fence && this.db.query("SELECT 1 FROM lifecycle_publication_intents WHERE scope=?").get(fence.scope))
      return selected;
    const files = this.db.query<{file_id:string},[string,string]>(
      "SELECT file_id FROM lifecycle_version_files WHERE item_id=? AND version_id=?");
    const occupied = this.db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=?");
    for (const {item,version} of rows) {
      if (occupied.get(item)) return new Set<string>();
      const members = files.all(item,version);
      if (members.length && members.every(row => available.has(row.file_id))) selected.add(item);
    }
    if (selected.size && fence && !this.advance(fence.scope,fence.revision).changes) return new Set<string>();
    for (const {item,version,publisher} of rows)
      if (selected.has(item)) this.publish(item,version,publisher);
    return selected;
  }

  private publishItem(item: string, version: string, publisher: string | null, refresh = false) {
    this.requireFiles(item,version);
    // Only the write that fills an empty slot announces availability.
    // A replay or replacement changes the active copy, not availability.
    const added = this.db.run(`INSERT INTO lifecycle_publications(item_id,version_id,status,publisher_id)
      VALUES(?,?,'active',?) ON CONFLICT(item_id,status) DO NOTHING`,[item,version,publisher]);
    if (added.changes) return true;
    if (!this.db.run(`UPDATE lifecycle_publications SET
      publisher_id=CASE WHEN ? AND version_id=? THEN publisher_id ELSE ? END, version_id=?
      WHERE item_id=? AND status='active'`,[Number(refresh),version,publisher,version,item]).changes) throw Error("Publication disappeared");
    return false;
  }

  // A later request can supply another part but cannot reparent the choice.
  pinCoordinator(version:string, parent:number, writer:number) {
    const result = this.db.run(`UPDATE lifecycle_versions AS v SET coordinator_id=j.acquisition_id
      FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      WHERE v.id=?1 AND j.id=?2 AND a.status='open' AND v.coordinator_id IS NULL
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=v.id)
        AND (EXISTS (SELECT 1 FROM lifecycle_version_items i JOIN lifecycle_job_handoffs h USING(item_id)
          WHERE i.version_id=v.id AND h.previous_job_id=j.id AND h.job_id=?3)
          OR (?3=j.id AND j.type='acquire' AND EXISTS (SELECT 1 FROM lifecycle_contributions d
            JOIN lifecycle_release_sources r ON r.acquisition_id=d.acquisition_id AND r.release_id=d.release_id
            JOIN lifecycle_source_pairs p ON p.acquisition_id=r.acquisition_id AND p.release_id=r.release_id
              AND p.transfer_id=d.transfer_id
            LEFT JOIN lifecycle_choices c ON c.version_id=v.id OR c.id=v.id
            WHERE d.version_id=v.id AND d.job_id=j.id AND d.position=0
              AND (c.owner_job_id=j.id OR c.id IS NULL))))`,[version,parent,writer]);
    if (!result.changes) throw new Error("Invalid publication coordinator");
  }

  removeWork(workId: string) {
    if (this.db.query(`SELECT 1 FROM lifecycle_version_items m JOIN lifecycle_items i ON i.id=m.item_id
      JOIN lifecycle_version_items sibling USING(version_id) JOIN lifecycle_items other ON other.id=sibling.item_id
      WHERE i.work_id=? AND other.work_id<>i.work_id LIMIT 1`).get(workId))
      throw new Error("Cannot remove a version shared with another work");
    this.db.run(`DELETE FROM lifecycle_versions WHERE id IN (
      SELECT v.version_id FROM lifecycle_version_items v JOIN lifecycle_items i ON i.id=v.item_id WHERE i.work_id=?)`,[workId]);
  }

  remove(version: string) {
    this.db.run("DELETE FROM lifecycle_versions WHERE id=?",[version]);
  }
}
