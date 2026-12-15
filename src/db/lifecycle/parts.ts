import type { Database } from "bun:sqlite";
import { completeParts, type PartOutput } from "@podible/engine/parts";
import { cancelledExecution, executionJoin } from "../execution-link";

// Planned slots are reservations, not proof that files exist. The latter
// still requires inspection and the inventory's version/file sources.
export function installParts(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_choices(
    id TEXT PRIMARY KEY, owner_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    version_id TEXT UNIQUE REFERENCES lifecycle_versions(id) ON DELETE CASCADE,
    parts INTEGER NOT NULL CHECK(parts>1)
  ) STRICT;
  CREATE TABLE IF NOT EXISTS lifecycle_choice_parts(
    choice_id TEXT NOT NULL REFERENCES lifecycle_choices(id) ON DELETE CASCADE,
    position INTEGER NOT NULL CHECK(position>=0), offer TEXT NOT NULL,
    writer_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    release_id TEXT, transfer_id TEXT, role TEXT CHECK(role IN ('inline','delegate','replaced')),
    PRIMARY KEY(choice_id,position), UNIQUE(choice_id,offer), UNIQUE(choice_id,transfer_id),
    CHECK((release_id IS NULL)=(transfer_id IS NULL)),
    CHECK((release_id IS NULL)=(role IS NULL)),
    CHECK(writer_job_id IS NULL OR release_id IS NOT NULL)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_choice_writers ON lifecycle_choice_parts(writer_job_id);
  CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_current_delegate ON lifecycle_choice_parts(release_id)
    WHERE role='delegate';`);
}

type Slot = { offer:string; writer:number|null; release:string|null; transfer:string|null; role:"inline"|"delegate"|"replaced"|null };
type Choice = { id:string; owner:number|null; version:string|null; slots:Slot[] };
type Binding = { id:string; position:number; writer:number; offer:string; release:string; transfer:string };

export class AcquisitionParts {
  constructor(private readonly db:Database, private readonly beforeWrite:()=>void) {}

  private writing() {
    if (!this.db.inTransaction) throw new Error("Ordered choice requires a transaction");
    this.beforeWrite();
  }

  start({id,owner,version=null,offers}: {
    id:string; owner:number|null; version?:string|null; offers:readonly string[];
  }) {
    this.writing();
    const prior = this.get(id);
    if (prior) {
      if (prior.owner !== owner || prior.version !== version || prior.slots.length !== offers.length ||
          prior.slots.some((slot,i) => slot.offer !== offers[i])) throw new Error("Ordered choice changed");
      return;
    }
    this.db.run("INSERT INTO lifecycle_choices(id,owner_job_id,version_id,parts) VALUES(?,?,?,?)",
      [id,owner,version,offers.length]);
    const insert = this.db.query("INSERT INTO lifecycle_choice_parts(choice_id,position,offer) VALUES(?,?,?)");
    offers.forEach((offer,i) => insert.run(id,i,offer));
  }

  get(id:string): Choice|null {
    const choice = this.db.query<{owner:number|null;version:string|null;parts:number},[string]>(
      "SELECT owner_job_id AS owner,version_id AS version,parts FROM lifecycle_choices WHERE id=?").get(id);
    if (!choice) return null;
    const slots = this.db.query<Slot & {position:number;valid:number},[string]>(`
      SELECT p.position,p.offer,p.writer_job_id AS writer,p.release_id AS release,p.transfer_id AS transfer,p.role,
        (p.release_id IS NULL OR (r.release_id IS NOT NULL AND t.transfer_id IS NOT NULL)) AS valid
      FROM lifecycle_choice_parts p LEFT JOIN jobs j ON j.id=p.writer_job_id
      LEFT JOIN lifecycle_acquisition_releases r ON r.acquisition_id=j.acquisition_id AND r.release_id=p.release_id
      LEFT JOIN lifecycle_acquisition_transfers t ON t.acquisition_id=j.acquisition_id AND t.transfer_id=p.transfer_id
      WHERE p.choice_id=? ORDER BY p.position`).all(id);
    if (slots.length !== choice.parts || slots.some((slot,i) => slot.position !== i || !slot.valid))
      throw new Error("Incomplete ordered choice ownership");
    return {id,owner:choice.owner,version:choice.version,slots};
  }

  proof(version:string, role:"inline"|"delegate", outputs:readonly PartOutput[]) {
    const row = this.db.query<{id:string},[string,number]>(`
      SELECT id FROM lifecycle_choices c WHERE version_id=?1 AND parts=?2
        AND (SELECT count(*) FROM lifecycle_version_transfers WHERE version_id=?1)=?2
        AND (SELECT count(*) FROM lifecycle_version_releases WHERE version_id=?1)=?2`).get(version,outputs.length);
    const choice = row && this.get(row.id);
    if (!choice || choice.version !== version) return null;
    const origins = this.db.query<{file:string;release:string|null;transfer:string|null},[string]>(`
      SELECT f.file_id AS file,r.release_id AS release,t.transfer_id AS transfer
      FROM lifecycle_version_files f
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN lifecycle_version_transfers t USING(version_id,acquisition_id)
      LEFT JOIN lifecycle_version_releases r USING(version_id,acquisition_id)
      WHERE f.version_id=?`).all(version);
    return completeParts(choice,role,outputs,origins) ? choice : null;
  }

  delegate(input:Omit<Binding,"transfer">) {
    const rows = this.db.query<{transfer:string},[number]>(`SELECT t.transfer_id AS transfer
      FROM lifecycle_acquisition_transfers t JOIN jobs j USING(acquisition_id) WHERE j.id=?`).all(input.writer);
    if (rows.length !== 1) throw new Error("Expected one transfer for a delegated part");
    this.bind({...input,transfer:rows[0]!.transfer});
  }

  bind({id,position,offer,writer,release,transfer}: Binding) {
    this.writing();
    const group = this.get(id), slot = group?.slots[position];
    // Delegation can skip an already imported release. Leave its slot
    // unowned: an import into another version does not fill this one.
    if (!group || !slot || slot.offer !== offer || slot.role === "replaced" ||
        (writer === group.owner && group.slots.slice(0,position).some(s => s.writer === null)))
      throw new Error("Mismatched ordered choice slot");
    if (slot.writer !== null) {
      if (slot.release !== release || slot.transfer !== transfer) throw new Error("Ordered choice identity changed");
      if (slot.writer === writer) return;
      if (slot.role !== "delegate") throw new Error("Ordered choice already has a writer");
    }
    const role = writer === group.owner ? "inline" : "delegate";
    if (role === "delegate") {
      if (group.slots.some(s => s.writer === writer)) throw new Error("Duplicate delegated writer");
      const previous = this.delegateFor(release);
      if (previous) {
        if (!this.db.run(`UPDATE lifecycle_choice_parts SET role='replaced'
          WHERE release_id=? AND transfer_id=? AND role='delegate' AND EXISTS (
            SELECT 1 FROM jobs j ${executionJoin} JOIN jobs next ON next.acquisition_id=j.acquisition_id
            WHERE j.id=writer_job_id AND next.id=? AND j.id<next.id AND ${cancelledExecution(this.db)})`,
          [release,transfer,writer]).changes) throw new Error("Ordered choice already has a writer");
      }
    }
    if (!this.db.run(`UPDATE lifecycle_choice_parts SET writer_job_id=?1,release_id=?2,transfer_id=?3,role=?6
      WHERE choice_id=?4 AND position=?5 AND EXISTS (
        SELECT 1 FROM jobs j JOIN lifecycle_acquisition_releases r USING(acquisition_id)
        JOIN lifecycle_acquisition_transfers t USING(acquisition_id)
        WHERE j.id=?1 AND r.release_id=?2 AND t.transfer_id=?3)`,[writer,release,transfer,id,position,role]).changes)
      throw new Error("Unbound ordered choice writer");
  }

  delegateFor(release:string) {
    return this.db.query<{writer:number|null},[string]>(`SELECT writer_job_id AS writer FROM lifecycle_choice_parts
      WHERE release_id=? AND role='delegate'`).get(release);
  }

  delegated(writer:number) {
    const matches = this.db.query<{id:string},[number]>(`
      SELECT c.id FROM lifecycle_choice_parts p JOIN lifecycle_choices c ON c.id=p.choice_id
      WHERE p.writer_job_id=? AND c.owner_job_id IS NOT p.writer_job_id`).all(writer);
    if (matches.length > 1) throw new Error("Ambiguous delegated writer");
    return matches.length ? this.get(matches[0]!.id) : null;
  }

  // A search can return the same releases in a different order. Reuse
  // only one exact selection; never infer its writer from the latest job.
  match(item:string,offers:readonly string[]) {
    const rows = this.db.query<{id:string},[string,number,string]>(`
      SELECT c.id FROM lifecycle_version_items v JOIN lifecycle_choices c ON c.version_id=v.version_id
      WHERE v.item_id=? AND c.parts=? AND NOT EXISTS (
        SELECT 1 FROM lifecycle_choice_parts p WHERE p.choice_id=c.id
          AND (p.role='replaced' OR p.offer IS NOT json_extract(?, '$['||p.position||']'))) LIMIT 2`).all(item,offers.length,JSON.stringify(offers));
    return rows.length === 1 ? this.get(rows[0]!.id) : null;
  }

  // Inline operations allocate the version only after successful inspection.
  linkVersion(id:string,writer:number,version:string) {
    this.writing();
    if (!this.db.run(`UPDATE lifecycle_choices SET version_id=?3
      WHERE id=?1 AND owner_job_id=?2 AND (version_id IS NULL OR version_id=?3)
      AND EXISTS (SELECT 1 FROM lifecycle_versions v JOIN jobs j USING(acquisition_id)
        WHERE v.id=?3 AND j.id=?2)`,[id,writer,version]).changes)
      throw new Error("Ordered choice cannot own this version");
  }

  assertPrefix(id:string,writer:number,parts:readonly {release:string;transfer:string}[],through:number) {
    const group = this.get(id);
    if (!group || group.owner !== writer || group.slots.length !== parts.length || !Number.isSafeInteger(through) ||
        through < 0 || through >= parts.length || group.slots.some((slot,i) => slot.offer !== parts[i]!.release ||
          (i <= through ? slot.role !== "inline" || slot.writer !== writer || slot.release !== parts[i]!.release ||
            slot.transfer !== parts[i]!.transfer : slot.writer !== null || slot.role !== null)))
      throw new Error("Mismatched selection checkpoint");
  }
}
