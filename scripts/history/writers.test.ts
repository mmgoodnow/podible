import { expect, test } from "bun:test";
import { audit } from "./writers";

async function inspect(files: Record<string, string>) {
  const checks = await audit(new Map(Object.entries(files)));
  return Object.fromEntries(checks.map(c => [c.id, c]));
}

test("identity, publisher facts, telemetry and append-only events are not competing owners", async () => {
  const checks = await inspect({
    "packages/lifecycle/a.ts": `
      db.run("INSERT INTO lifecycle_items VALUES(?)");
      db.run("UPDATE lifecycle_items SET format=?");
      db.run("INSERT INTO lifecycle_events VALUES(?)");
    `,
    "packages/lifecycle/b.ts": 'db.run("INSERT INTO lifecycle_events VALUES(?)")',
    "src/album.ts": `
      // dbSql.deleteFrom("lifecycle_items")
      db.query("SELECT 'DELETE FROM lifecycle_items' FROM lifecycle_items");
      dbSql.insertInto("album_version_keys").values({ version_id, facts_json });
      dbSql.insertInto("album_request_keys").values({ user_id, request_key });
      db.run("INSERT INTO lifecycle_album_items(item_id,track_id) VALUES(?,?)");
      dbSql.insertInto("app_login_attempts").values({ state });
      repo.setJsonState("probe-cache:1", result);
    `,
    "src/catalog.sql": `
      -- DELETE FROM lifecycle_items;
      CREATE TABLE lifecycle_album_items(item_id TEXT PRIMARY KEY REFERENCES lifecycle_items, track_id INTEGER);
      CREATE TRIGGER guard BEFORE UPDATE OF id ON lifecycle_items BEGIN SELECT 1; END;
    `,
  });
  expect(Object.values(checks).filter(c => !c.pass)).toEqual([]);
});

test("raw SQL, trigger bodies and typed builders identify actual competing modules", async () => {
  const c = await inspect({
    "packages/lifecycle/a.ts": 'db.run("INSERT OR IGNORE INTO lifecycle_versions VALUES(?)")',
    "packages/lifecycle/b.ts": 'q.updateTable("lifecycle_versions as v").set({status})',
    "src/catalog.sql": `
      CREATE TRIGGER remove AFTER DELETE ON local_keys BEGIN
        DELETE FROM [lifecycle_versions] WHERE id=OLD.id;
      END;
    `,
    "src/another.ts": `
      db.exec(\`WITH ids AS (SELECT 1) UPDATE /* comment */ main."lifecycle_versions" AS v SET id=1;
        REPLACE INTO lifecycle_choices VALUES(1)\`);
      q.deleteFrom("operations");
    `,
    "src/store.ts": 'q.insertInto("operations").values(row)',
  });
  expect(c.WR02.detail).toContain("lifecycle_choices replace src/another.ts");
  expect(c.WR02.detail).toContain("lifecycle_versions update src/another.ts");
  expect(c.WR02.detail).toContain("lifecycle_versions delete src/catalog.sql:3");
  expect(c.WR03.detail).toContain("packages/lifecycle/a.ts");
  expect(c.WR03.detail).toContain("packages/lifecycle/b.ts");
  expect(c.WR05.pass).toBe(false);
});

test("computed raw and typed targets, decision sidecars and JSON checkpoints", async () => {
  const c = await inspect({
    "src/other.ts": `
      function write(kind: "album" | "film", unknown: string) {
        const table = \`\${kind}_attempt_keys\` as const;
        q.updateTable(table).set({decision_json: value});
        db.run(\`INSERT INTO \${kind}_requests(id) VALUES(?)\`);
        q.deleteFrom(unknown);
        repo.setJsonState("recovery-operation:1", state);
      }`,
  });
  expect(c.WR01.pass).toBe(false);
  for (const family of ["album", "film"]) {
    expect(c.WR04.detail).toContain(family + "_attempt_keys");
    expect(c.WR04.detail).toContain(family + "_requests");
  }
  expect(c.WR04.detail).toContain("app_state");
  expect(c.WR06.detail).toContain("? delete src/other.ts");
});
