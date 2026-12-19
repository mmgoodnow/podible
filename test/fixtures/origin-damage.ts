import type { Database } from "bun:sqlite";
import { expect } from "bun:test";

// Exercise both write-time protection and readers of already damaged databases.
export function damageOrigin(db:Database, sql:string, params:string[] = []) {
  const write = () => db.run(sql,params);
  expect(write).toThrow(/FOREIGN KEY/);
  db.exec("PRAGMA foreign_keys=OFF");
  try {
    expect(write().changes).toBe(1);
  } finally {
    db.exec("PRAGMA foreign_keys=ON");
  }
  expect(db.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(db.query("PRAGMA foreign_key_check(lifecycle_version_origins)").all()).toHaveLength(1);
}
