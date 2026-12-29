import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { AttemptStore, attemptScope, reservationManifest } from "./attempts";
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
  const rows = typedAll(db, sql<{ selected:number|null; shared:number|null }>`
    WITH requested AS (SELECT value FROM json_each(${JSON.stringify(fileIds)})), owned AS (
      SELECT value ->> '$.item' AS item_id,value ->> '$.version' AS version_id FROM json_each(${JSON.stringify(selections)})
    )
    SELECT max(p.status='active' AND o.item_id IS NOT NULL) AS selected,
      max(b.version_id IS NOT NULL OR p.status='staged' OR
        (p.status='active' AND o.item_id IS NULL)) AS shared
    FROM requested LEFT JOIN lifecycle_version_files f ON f.file_id=requested.value
    LEFT JOIN lifecycle_publications p USING(version_id,item_id)
    LEFT JOIN lifecycle_publication_intents b ON b.version_id=f.version_id
    LEFT JOIN owned o ON o.item_id=p.item_id AND o.version_id=p.version_id
    GROUP BY requested.value`);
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
export const retainedVersionFiles = (itemsJson: string) => sql`
  WITH wanted(item_id) AS (SELECT value FROM json_each(${itemsJson})),
  intact AS MATERIALIZED (
    SELECT v.id FROM lifecycle_versions v WHERE v.id IN (
      SELECT version_id FROM lifecycle_version_items WHERE item_id IN wanted
    ) AND v.file_manifest=${sql.raw(fileManifest)}
  )
  SELECT m.version_id,m.item_id,m.sequence,f.id,f.path,f.size_bytes FROM intact v
  JOIN lifecycle_version_files m ON m.version_id=v.id
  JOIN lifecycle_files f ON f.id=m.file_id WHERE m.item_id IN wanted`;

// Surviving links alone cannot prove that the recorded set is complete.
export function assertVersionMembership(db: Database, version: string) {
  if (!typedGet(db, dbSql.selectFrom("lifecycle_versions as v").select("id")
    .where("id", "=", version).where("file_manifest", "=", sql.raw<string>(fileManifest))))
    throw new Error("Incomplete version membership");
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
    typedRun(this.db, dbSql.insertInto("lifecycle_publication_scopes").values({ id: scope })
      .onConflict(oc => oc.doNothing()));
  }

  // A one-shot destination belongs to this attempt, not to a permanent library view.
  close(scope:string,version:string) {
    this.clear(scope,version);
    typedRun(this.db, dbSql.deleteFrom("lifecycle_publication_scopes").where("id", "=", scope));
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
    const intent = dbSql.insertInto("lifecycle_publication_intents")
      .columns(["scope", "expected_revision", "created_at", "version_id", "item_count", "publisher_id"])
      .expression(dbSql.selectFrom("lifecycle_publication_scopes")
        .select(eb => ["id", "revision", eb.val(at).as("created_at"), eb.val(version).as("version_id"),
          eb.val(items.length).as("item_count"), eb.val(publisher).as("publisher_id")])
        .where("id", "=", scope).where("revision", "=", revision));
    if (!typedRun(this.db, intent).changes) throw new Error("Stale publication revision");
    for (const item of items) this.stageItem(item,version,scope);
    this.recordPin(this.incumbents(scope,revision,version,publisher),at);
  }

  private matchesPin(pin:{anchor:string;event:string;reference:string}) {
    return typedGet(this.db, dbSql.selectFrom("lifecycle_events").select("reference")
      .where("item_id", "=", pin.anchor).where("event", "=", pin.event).orderBy("sequence", "desc").limit(1))?.reference===pin.reference;
  }

  private recordPin(pin:{anchor:string;event:string;reference:string},at:string) {
    typedRun(this.db, dbSql.insertInto("lifecycle_events").values({
        item_id: pin.anchor, event: pin.event, reference: pin.reference, occurred_at: at,
      }));
  }

  // Revision alone cannot detect changes made by another scope or a lost
  // incumbent. Pin before publisher I/O; retries must not renew this proof.
  private incumbents(scope:string, revision:number, version:string, publisher:string|null) {
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_publications as s")
      .leftJoin("lifecycle_publications as p", join => join
        .onRef("p.item_id", "=", "s.item_id").on("p.status", "=", "active"))
      .select(["s.item_id as id", "p.version_id as active"])
      .where("s.scope", "=", scope).orderBy("s.item_id"));
    if (!rows.length) throw new IncompletePublication(scope);
    const files = typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_version_files as m", join => join
        .onRef("m.version_id", "=", "p.version_id").onRef("m.item_id", "=", "p.item_id"))
      .innerJoin("lifecycle_files as f", "f.id", "m.file_id")
      .select(["m.item_id", "m.sequence", "m.file_id", "f.path", "f.size_bytes"])
      .where("p.scope", "=", scope).orderBy("m.item_id").orderBy("m.sequence").orderBy("m.file_id"))
      .map(row => [row.item_id, row.sequence, row.file_id, row.path, row.size_bytes]);
    return {anchor:rows[0]!.id,event:"promotion:"+scope,rows,
      reference:fingerprint([scope,revision,version,publisher,rows,files])};
  }

  deselect(scope:string, revision:number, item:string) {
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_publication_intents").select("scope")
      .where("scope", "=", scope)))
      throw Error("Another publication is pending");
    const changed = this.advance(scope,revision);
    if (changed.changes) this.unpublish(item);
    return changed;
  }

  advance(scope: string, revision: number) {
    return typedRun(this.db, dbSql.updateTable("lifecycle_publication_scopes")
      .set(eb => ({ revision: eb("revision", "+", 1) }))
      .where("id", "=", scope).where("revision", "=", revision));
  }

  static batch(db:Database, scope: string, version?: string) {
    const intent = typedGet(db, dbSql.selectFrom("lifecycle_publication_intents").select(["version_id", "expected_revision", "item_count", "publisher_id"])
      .where("scope", "=", scope));
    if (!intent) return null;
    if (version !== undefined && intent.version_id !== version) throw new Error("Another publication is pending");
    const rows = typedAll(db, dbSql.selectFrom("lifecycle_publications").select(["item_id", "version_id"])
      .where("scope", "=", scope));
    if (rows.length !== intent.item_count || rows.some(row => row.version_id !== intent.version_id))
      throw new IncompletePublication(scope);
    return { scope, version:intent.version_id, revision:intent.expected_revision, items:rows.map(row => row.item_id), publisher:intent.publisher_id };
  }

  recovery(scope: string, version: string) {
    const batch = VersionStore.batch(this.db,scope,version);
    if (!batch) return "gone";
    const selected = typedGet(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_publications as active", join => join
        .onRef("active.item_id", "=", "p.item_id").onRef("active.version_id", "=", "p.version_id"))
      .select(eb => eb.fn.countAll<number>().as("n"))
      .where("active.status", "=", "active").where("p.scope", "=", scope))!.n;
    if (!selected) return "abort";
    if (selected !== batch.items.length) throw new IncompletePublication(scope);
    return "verify";
  }

  clear(scope: string, version: string) {
    if (!VersionStore.batch(this.db,scope,version)) return;
    typedRun(this.db, dbSql.deleteFrom("lifecycle_publications").where("scope", "=", scope));
    typedRun(this.db, dbSql.deleteFrom("lifecycle_publication_intents").where("scope", "=", scope));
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
    assertVersionMembership(this.db,version);
    if (expected) {
      equalCoverage(ids,expected.map(row=>row.id));
      if (expected.some(row=>members.find(m=>m.id===row.id)?.active!==row.active)) return null;
    }
    if (!this.matchesPin(pin)) throw Error("Selection changed during publication");
    if (quality!=="replacement" && (quality!=="initial" || members.some(row=>row.active && row.active!==version)))
      return null;
    if (publisher && !typedGet(this.db, sql`SELECT 1 FROM lifecycle_acquisitions a WHERE a.id=${publisher} AND a.status<>'cancelled'
      AND NOT EXISTS (SELECT 1 FROM json_each(${JSON.stringify(verified)}) i WHERE NOT EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items m WHERE m.acquisition_id=a.id AND m.item_id=i.value))`)) throw Error("Missing publication authority");
    if (!this.advance(fence.scope,fence.revision).changes) throw Error("Scope changed during publication");
    const first = verified.filter(item=>this.publishItem(item,version,publisher));
    if (input.finishAt && publisher) {
      const {finishAt} = input;
      this.close(attemptScope(publisher),version);
      for (const item of verified) typedRun(this.db, dbSql.insertInto("lifecycle_events").values({
          item_id: item, event: "activated", reference: version, occurred_at: finishAt,
        }));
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
    typedRun(this.db, dbSql.insertInto("lifecycle_versions").values({
        id: input.id, acquisition_id: input.acquisitionId, created_at: input.createdAt,
      }));
    for (const { itemId, files } of input.items) {
      typedRun(this.db, dbSql.insertInto("lifecycle_version_items").values({ version_id: input.id, item_id: itemId }));
      this.link(input.id,itemId,files,input.acquisitionId);
    }
    this.seal(input.id);
  }

  private seal(version: string) {
    typedRun(this.db, dbSql.updateTable("lifecycle_versions as v")
      .set({ file_manifest: sql.raw<string>(fileManifest) }).where("id", "=", version));
  }

  private link(version: string, item: string, files: readonly FileRef[], acquisition: string | null) {
    for (const file of files) {
      typedRun(this.db, dbSql.insertInto("lifecycle_version_files").values({
          version_id: version, item_id: item, file_id: file.id, sequence: file.sequence,
        }));
      const source = file.sourceId === undefined ? acquisition : file.sourceId;
      if (source !== null)
        typedRun(this.db, dbSql.insertInto("lifecycle_file_sources").values({
            version_id: version, item_id: item, file_id: file.id, acquisition_id: source,
            part: file.part ?? 0,
          }));
    }
  }

  // Shared projections can advance together only for an exact append to
  // every sealed prefix. Ordinary edits still require exclusive membership.
  spliceFiles(version: string, item: string, at: number, removed: readonly string[],
    added: readonly Omit<FileRef, "sequence">[], aliases: readonly string[] = []) {
    const members = typedAll(this.db, sql<{item:string;size:number}>`
      SELECT i.item_id AS item,count(f.file_id) AS size FROM lifecycle_version_items i
      LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
      WHERE i.version_id=${version} GROUP BY i.item_id`);
    const coverage = members.find(m => m.item===item);
    if (aliases.length) {
      equalCoverage([item,...aliases], members.map(m=>m.item));
      if (removed.length || !added.length || members.some(m=>m.size!==at) ||
          !added.every(f=>f.sourceId) || typedGet(this.db,sql`
            SELECT 1 FROM lifecycle_version_files f JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
            WHERE f.version_id=${version} AND f.item_id<>${item} AND NOT EXISTS(
              SELECT 1 FROM lifecycle_version_files base JOIN lifecycle_file_sources o USING(version_id,item_id,file_id)
              WHERE base.version_id=f.version_id AND base.item_id=${item} AND base.file_id=f.file_id
                AND base.sequence=f.sequence AND o.acquisition_id=s.acquisition_id AND o.part=s.part) LIMIT 1`))
        throw Error("Invalid shared append");
    } else if (members.length!==1) throw Error("Unexpected version coverage");
    if (!coverage || !Number.isSafeInteger(at) || at < 0 || at + removed.length > coverage.size)
      throw new Error("Unexpected version coverage");
    // Cleanup may discard every survivor of a broken seal, never certify a subset.
    const clearing = !added.length && removed.length === coverage.size;
    if (!clearing) assertVersionMembership(this.db,version);
    if (removed.length && typedRun(this.db, sql`DELETE FROM lifecycle_version_files AS f
      WHERE version_id=${version} AND EXISTS (SELECT 1 FROM json_each(${JSON.stringify(removed)}) d
        WHERE d.value=f.file_id AND (${Number(clearing)} OR f.sequence=${at}+d.key))`).changes !== removed.length)
      throw new Error("Unexpected version component");
    const delta = added.length - removed.length;
    if (delta) typedRun(this.db, dbSql.updateTable("lifecycle_version_files")
      .set(eb => ({ sequence: eb("sequence", "+", delta) }))
      .where("version_id", "=", version).where("sequence", ">=", at + removed.length));
    for (const member of members) this.link(version,member.item,added.map((file,i) => ({...file,sequence:at+i})),null);
    typedRun(this.db, sql`UPDATE lifecycle_versions SET acquisition_id=(
      SELECT CASE WHEN count(*)=count(s.acquisition_id) AND min(s.acquisition_id)=max(s.acquisition_id)
        THEN min(s.acquisition_id) END FROM lifecycle_version_files f
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id) WHERE f.version_id=${version}
    ) WHERE id=${version}`);
    if (!aliases.length) typedRun(this.db, dbSql.updateTable("lifecycle_publications").set({ publisher_id: null })
      .where("version_id", "=", version).where("publisher_id", "is not", null));
    this.seal(version);
  }

  // A second policy on the same work can select an existing version.
  share(version: string, from: string, to: string) {
    this.requireFiles(from,version);
    assertVersionMembership(this.db,version);
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_items as a")
      .innerJoin("lifecycle_items as b", join => join
        .onRef("b.work_id", "=", "a.work_id").onRef("b.format", "=", "a.format"))
      .select("a.id").where("a.id", "=", from).where("b.id", "=", to))) throw new Error("Incompatible version items");
    if (!typedRun(this.db, dbSql.insertInto("lifecycle_version_items").values({ version_id: version, item_id: to })
      .onConflict(oc => oc.doNothing())).changes) return;
    typedRun(this.db, dbSql.insertInto("lifecycle_version_files")
      .columns(["version_id", "item_id", "file_id", "sequence"])
      .expression(dbSql.selectFrom("lifecycle_version_files")
        .select(eb => ["version_id", eb.val(to).as("item_id"), "file_id", "sequence"])
        .where("version_id", "=", version).where("item_id", "=", from)));
    typedRun(this.db, dbSql.insertInto("lifecycle_file_sources")
      .columns(["version_id", "item_id", "file_id", "acquisition_id", "part"])
      .expression(dbSql.selectFrom("lifecycle_file_sources")
        .select(eb => ["version_id", eb.val(to).as("item_id"), "file_id", "acquisition_id", "part"])
        .where("version_id", "=", version).where("item_id", "=", from)));
    this.seal(version);
  }

  coverPolicy(version:string, from:string, to:string, publisher:string) {
    const attempts = new AttemptStore(this.db);
    const sources = typedAll(this.db, sql<{id:string}>`
      SELECT acquisition_id AS id FROM lifecycle_file_sources WHERE version_id=${version} AND item_id=${from} UNION SELECT ${publisher}`);
    for (const {id} of sources) attempts.cover(id,[to],"evidence");
  }

  // Withdraw only the published mappings that use this failed source.
  // Other versions are never candidates for promotion during a source update.
  withdrawSource(release: string) {
    typedRun(this.db, sql`DELETE FROM lifecycle_publications
      WHERE status='active' AND (version_id,item_id) IN (
        SELECT s.version_id,s.item_id FROM lifecycle_file_sources s
        JOIN lifecycle_release_sources r ON r.acquisition_id=s.acquisition_id AND r.part=s.part
        WHERE r.release_id=${release})`);
  }

  invalidate(selections:readonly {item:string;version:string}[],files:string[],at:string) {
    if (publicationFileUse(this.db,files,selections)!=="exclusive") throw Error("Lost file ownership changed");
    for (const {item,version} of selections) {
      assertVersionMembership(this.db,version);
      if (!typedRun(this.db, sql`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT item_id,'content-lost',file_id,${at} FROM lifecycle_version_files
        WHERE item_id=${item} AND version_id=${version} AND file_id IN (SELECT value FROM json_each(${JSON.stringify(files)}))`).changes || !this.unpublish(item,version).changes)
        throw Error("Lost selection changed");
    }
  }

  private requireFiles(item: string, version: string) {
    if (typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(lostVersionFiles)} WHERE version_id=${version} AND item_id=${item}`)) throw Error("Version contains confirmed missing content");
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_version_files").select("version_id")
      .where("version_id", "=", version).where("item_id", "=", item)))
      throw new Error("Missing item files");
  }

  private stageItem(item: string, version: string, scope: string) {
    this.requireFiles(item,version);
    typedRun(this.db, dbSql.insertInto("lifecycle_publications").values({
        item_id: item, version_id: version, status: "staged", scope,
      }));
  }

  unpublish(item: string, expected: string | null = null) {
    return typedRun(this.db, dbSql.deleteFrom("lifecycle_publications")
      .where("item_id", "=", item).where("status", "=", "active")
      .where(eb => eb.or([sql<boolean>`${expected} IS NULL`, eb("version_id", "=", expected)])));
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
    if (fence && typedGet(this.db, dbSql.selectFrom("lifecycle_publication_intents").select("scope")
      .where("scope", "=", fence.scope)))
      return selected;
    for (const {item,version} of rows) {
      if (typedGet(this.db, dbSql.selectFrom("lifecycle_publications").select("item_id").where("item_id", "=", item))) return new Set<string>();
      const members = typedAll(this.db, dbSql.selectFrom("lifecycle_version_files").select("file_id")
        .where("item_id", "=", item).where("version_id", "=", version));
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
    const added = typedRun(this.db, dbSql.insertInto("lifecycle_publications").values({
        item_id: item, version_id: version, status: "active", publisher_id: publisher,
      })
      .onConflict(oc => oc.columns(["item_id", "status"]).doNothing()));
    if (added.changes) return true;
    if (!typedRun(this.db, dbSql.updateTable("lifecycle_publications")
      .set(eb => ({
        publisher_id: eb.case().when(eb.and([sql<boolean>`${Number(refresh)}`, eb("version_id", "=", version)]))
          .then(eb.ref("publisher_id")).else(publisher).end(),
        version_id: version,
      }))
      .where("item_id", "=", item).where("status", "=", "active")).changes) throw Error("Publication disappeared");
    return false;
  }

  coordinateRecording(version:string, item:string, writer:string, storageItem = item) {
    if (!typedRun(this.db, sql`UPDATE lifecycle_versions AS v SET coordinator_id=${writer}
      WHERE v.id=${version} AND v.coordinator_id IS NULL AND v.acquisition_id IS NULL
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=v.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files WHERE version_id=v.id)
        AND EXISTS (SELECT 1 FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items m
          ON m.acquisition_id=a.id AND m.reserved=1 JOIN lifecycle_items claimed ON claimed.id=m.item_id
          JOIN lifecycle_items backing ON backing.work_id=claimed.work_id AND backing.format=claimed.format
          JOIN lifecycle_acquisition_items evidence ON evidence.acquisition_id=a.id AND evidence.item_id=backing.id
          JOIN lifecycle_version_items i ON i.item_id=backing.id AND i.version_id=v.id
          WHERE claimed.id=${item} AND backing.id=${storageItem} AND a.id=${writer} AND a.status='open'
            AND a.reservation_manifest=${sql.raw(reservationManifest)})`).changes)
      throw Error("Invalid recording coordinator");
  }

  // A later request can supply another part but cannot reparent the choice.
  pinCoordinator(version:string, parent:number, writer:number) {
    const result = typedRun(this.db, sql`UPDATE lifecycle_versions AS v SET coordinator_id=j.acquisition_id
      FROM operation_receipts j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      WHERE v.id=${version} AND j.id=${parent} AND a.status='open' AND v.coordinator_id IS NULL
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=v.id)
        AND (EXISTS (SELECT 1 FROM lifecycle_version_items i JOIN lifecycle_job_handoffs h USING(item_id)
          WHERE i.version_id=v.id AND h.previous_job_id=j.id AND h.job_id=${writer})
          OR (${writer}=j.id AND j.type='acquire' AND EXISTS (SELECT 1 FROM lifecycle_contributions d
            JOIN lifecycle_release_sources r ON r.acquisition_id=d.acquisition_id AND r.release_id=d.release_id
            JOIN lifecycle_source_pairs p ON p.acquisition_id=r.acquisition_id AND p.release_id=r.release_id
              AND p.transfer_id=d.transfer_id
            LEFT JOIN lifecycle_choices c ON c.version_id=v.id OR c.id=v.id
            WHERE d.version_id=v.id AND d.job_id=j.id AND d.position=0
              AND (c.owner_job_id=j.id OR c.id IS NULL))))`);
    if (!result.changes) throw new Error("Invalid publication coordinator");
  }

  removeWork(workId: string) {
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_version_items as m")
      .innerJoin("lifecycle_items as i", "i.id", "m.item_id")
      .innerJoin("lifecycle_version_items as sibling", "sibling.version_id", "m.version_id")
      .innerJoin("lifecycle_items as other", "other.id", "sibling.item_id")
      .select("m.item_id").where("i.work_id", "=", workId).whereRef("other.work_id", "<>", "i.work_id").limit(1)))
      throw new Error("Cannot remove a version shared with another work");
    typedRun(this.db, dbSql.deleteFrom("lifecycle_versions").where("id", "in",
        dbSql.selectFrom("lifecycle_version_items as v")
          .innerJoin("lifecycle_items as i", "i.id", "v.item_id")
          .select("v.version_id").where("i.work_id", "=", workId)));
  }

  remove(version: string) {
    typedRun(this.db, dbSql.deleteFrom("lifecycle_versions").where("id", "=", version));
  }
}
