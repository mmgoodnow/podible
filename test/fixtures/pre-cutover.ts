import type { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";

const schema = readFileSync(new URL("./pre-cutover.sql",import.meta.url),"utf8");

// Only for empty fixtures. Step 34 (journal finalization) is intentionally separate.
export function installPreCutoverSchema(db: Database) {
  db.transaction(() => {
    db.exec(schema);
    db.run(`WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<74)
      INSERT INTO schema_migrations(id,applied_at) SELECT n,? FROM ids WHERE n<>34`, [new Date().toISOString()]);
  })();
}
