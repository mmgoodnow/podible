import type { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";

const schema = readFileSync(new URL("./pre-cutover.sql",import.meta.url),"utf8");

// The closed Cyprus backup already used application operations.
export function installPreCutoverSchema(db: Database) {
  db.transaction(() => {
    db.exec(schema);
    db.run(`WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<74)
      INSERT INTO schema_migrations(id,applied_at) SELECT n,? FROM ids`, [new Date().toISOString()]);
  })();
}
