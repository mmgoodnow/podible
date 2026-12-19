import type { Database } from "bun:sqlite";

export function installRecovery(db: Database) {
  db.exec(`CREATE TABLE lifecycle_choice_recovery(
    id INTEGER PRIMARY KEY,
    ranking_id TEXT UNIQUE,
    choice_id TEXT UNIQUE REFERENCES lifecycle_choices(id) ON DELETE SET NULL,
    coordinator_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    decision TEXT CHECK(decision IN ('parent','child','stop')),
    successor_job_id INTEGER UNIQUE REFERENCES jobs(id) ON DELETE SET NULL,
    CHECK(successor_job_id IS NULL OR decision IS 'child')
  ) STRICT`);
}
