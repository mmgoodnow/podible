import type { Database } from "bun:sqlite";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";
import { requireCurrentInstallation } from "../src/db/lifecycle/installation";

// Offline handoff only. The operator has already made a verified backup and
// reconciled outstanding writers on a separate copy. Never run on startup.
// Use the exact schema from the last worker that understood the old receipts.
export function prepareRevision56(copy: Database) {
  const source=execFileSync("git",["show","92caa59b8fd4ec79366c7abf2fce1bce415b5123:packages/lifecycle/engine-journal.ts"],
    {cwd:resolve(import.meta.dir,".."),encoding:"utf8"});
  const journal=source.match(/export const journalSchema = `([\s\S]*?)`;/)?.[1];
  if (!journal || copy.inTransaction) throw Error("Missing archived schema or database already in use");
  copy.exec("PRAGMA foreign_keys=ON");
  copy.transaction(()=>{
    const versions=copy.query("SELECT revision FROM lifecycle_installation").values();
    if (versions.length!==1 || versions[0]?.[0]!==56 ||
        copy.query("SELECT 1 FROM job_commands LIMIT 1").get() ||
        copy.query("SELECT 1 FROM job_executions WHERE owner_token IS NOT NULL LIMIT 1").get() ||
        copy.query("SELECT 1 FROM operations WHERE status='running' OR lease IS NOT NULL LIMIT 1").get())
      throw Error("Expected a closed revision 56 copy");
    copy.exec(`
      ALTER TABLE lifecycle_choices ADD COLUMN owner_acquisition_id TEXT REFERENCES lifecycle_acquisitions(id)
        CHECK(owner_acquisition_id IS NULL OR owner_job_id IS NULL);
      ALTER TABLE lifecycle_choice_parts ADD COLUMN writer_acquisition_id TEXT REFERENCES lifecycle_acquisitions(id)
        CHECK(writer_acquisition_id IS NULL OR writer_job_id IS NULL);
    `);
    copy.exec(journal);
    copy.exec("UPDATE lifecycle_installation SET revision=61 WHERE revision=56");
    requireCurrentInstallation(copy,61);
    if (copy.query("PRAGMA foreign_key_check").get()) throw Error("Invalid references in prepared copy");
  }).immediate();
}
