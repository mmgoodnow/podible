import { expect, test } from "bun:test";
import { audit, sources } from "./writers";

test("current production tree satisfies writer, store and SQL contracts", async () => {
  const checks = await audit(sources());
  expect(checks.map(c => c.id)).toEqual(Array.from({length:10}, (_,i) => "WR" + String(i+1).padStart(2,"0")));
  expect(checks.filter(c => !c.pass)).toEqual([]);
}, 60_000);

async function inspect(files: Record<string, string>) {
  const checks = await audit(new Map(Object.entries(files)));
  return Object.fromEntries(checks.map(c => [c.id, c]));
}

test("schema conversion cannot substitute for the runtime operation owner or bring back a job writer", async () => {
  const conversion = { "src/db/operation-upgrade.ts": 'dbSql.insertInto("operations").values(row);' };
  const missing = await inspect(conversion);
  expect(missing.WR07.detail).toContain("operations insert");
  const writer = { "src/db/operations.ts": 'dbSql.insertInto("operations").values(row);' };
  expect((await inspect({ ...conversion, ...writer })).WR05.pass).toBe(true);
  for (const name of ["jobs", "job_commands", "job_executions", "operations"]) {
    const result = await inspect({ ...writer, "src/worker/side.ts": 'dbSql.insertInto("' + name + '").values(row);' });
    expect(result.WR05.pass).toBe(false);
  }
});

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
  expect(Object.values(checks).slice(0,6).filter(c => !c.pass)).toEqual([]);
  expect(checks.WR07.detail).toContain("lifecycle_acquisitions");
  expect(checks.WR09.pass).toBe(false);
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

test("builder conflict updates are not append-only events or identity extensions", async () => {
  const c = await inspect({
    "src/catalog.sql": "CREATE TABLE lifecycle_track_items(item_id TEXT PRIMARY KEY REFERENCES lifecycle_items, track_id INTEGER);",
    "src/projection.ts": `
      dbSql.insertInto("lifecycle_track_items").columns(["item_id", "track_id"]).expression(q)
        .onConflict(oc => oc.column("item_id").doNothing());
      dbSql.insertInto("lifecycle_track_items").values({item_id: x, track_id: y});
    `,
    "src/escape.ts": `
      dbSql.insertInto("lifecycle_track_items").values({item_id, track_id})
        .onConflict(oc => oc.column("item_id").doUpdateSet({track_id}));
      dbSql.insertInto("lifecycle_track_items").orReplace().values({item_id, track_id});
      dbSql.insertInto("film_keys").values({ id }).onConflict(oc => oc.column("id")
        .where("enabled", "=", 1).doUpdateSet({ decision_json: next }));
      function change(kind: "movie"|"tv") {
        const table = kind + "_attempt_keys";
        sql\`INSERT INTO \${sql.table(table)}(id) VALUES(\${id})
          ON CONFLICT(id) DO UPDATE SET transfer_status=\${status}\`;
      }
    `,
    "packages/lifecycle/a.ts": `dbSql.insertInto("lifecycle_events").values(row)
      .onConflict(oc => oc.column("id").doUpdateSet({ event }));`,
    "packages/lifecycle/b.ts": `sql\`INSERT INTO lifecycle_events(item_id) VALUES(\${id}) ON CONFLICT DO UPDATE SET event='reset'\``,
  });
  expect(c.WR02.detail).not.toContain("projection.ts");
  expect(c.WR02.detail).toContain("lifecycle_track_items upsert src/escape.ts");
  expect(c.WR03.detail).toContain("lifecycle_events");
  for (const table of ["film_keys", "movie_attempt_keys", "tv_attempt_keys"]) expect(c.WR04.detail).toContain(table);
  expect(c.WR06.pass).toBe(true);
});

test("a creation without an update owner is not a durable writer", async () => {
  const c = await inspect({
    "packages/lifecycle/requests.ts": 'dbSql.insertInto("lifecycle_requests").values(row);',
    "packages/lifecycle/reuse.ts": 'dbSql.insertInto("lifecycle_reuse_operations").values(row).onConflict(oc => oc.column("id").doUpdateSet(row));',
  });
  expect(c.WR07.detail).toContain("lifecycle_requests update");
  expect(c.WR07.detail).not.toContain("lifecycle_requests insert");
  expect(c.WR07.detail).not.toContain("lifecycle_reuse_operations");
});

test("only assembly owns BooksRepo; mandatory key forwarding is not a catch-all", async () => {
  const c = await inspect({
    "src/repo.ts": "export class BooksRepo {}",
    "server.ts": 'import {BooksRepo} from "./src/repo"; new BooksRepo();',
    "src/runtime/worker-bootstrap.ts": 'import {BooksRepo} from "../repo";',
    "src/ports.ts": `
      type StoreKey = "catalog" | "transaction" | "assets";
      export type Access<K extends StoreKey> = { [P in K]: unknown };
      export type Stores<K extends StoreKey> = { readonly repo: Access<K> };
      export type Task<K extends StoreKey> = Stores<K>;
    `,
    "src/good.ts": `
      import type { Access, Stores, Task } from "./ports";
      type Need = "catalog" | "transaction";
      type A = Access<Need> & Stores<"assets">;
      type B = Task<"assets">;
      const text = "BooksRepo";
    `,
    "src/bad.ts": `import type { BooksRepo as All } from "./repo.js"; type X = Pick<All,"assets">;`,
    "src/barrel.ts": 'export * from "./repo";',
    "packages/other/types.ts": 'type Global = typeof import("../../src/repo");',
    "src/dynamic.ts": 'void import("./repo"); const r = require("./repo.ts");',
    "src/replaced.ts": 'import type { Repository as Context } from "./runtime/capabilities";',
    "src/wide.ts": `
      import type { Access as Grant, Stores, Task } from "./ports";
      type All = StoreKey;
      type One = Grant<any>;
      type Two = Stores;
      type Three = Task<All>;
      type Four = Access<keyof Everything>;
      type Default<K extends StoreKey = StoreKey> = Stores<K>;
    `,
  });
  for (const bad of ["bad.ts","barrel.ts","types.ts","dynamic.ts","Repository","Grant<any>","Stores","Task<All>","Access<keyof","required"])
    expect(c.WR08.detail).toContain(bad);
  for (const good of ["good.ts","ports.ts","src/repo.ts","server.ts","worker-bootstrap.ts"])
    expect(c.WR08.detail).not.toContain(good);
});

test("only static schema, connection control, metadata reads and the actual driver may use native SQL", async () => {
  const c = await inspect({
    "src/schema.ts": 'export const table = "CREATE TABLE items(id INTEGER);";',
    "src/install.ts": `import {table} from "./schema";
      db.exec(table + "CREATE INDEX by_id ON items(id)");
      db.exec("PRAGMA foreign_keys = ON; BEGIN IMMEDIATE; COMMIT");
      db.query("SELECT 1 FROM sqlite_schema WHERE type='table'").get();
      db.query("SELECT name FROM pragma_table_info(?)").all(table);
      typedGet(db, dbSql.selectFrom("items").select("id"));
      req.query("page"); await job.run(); /word/.exec(value);
    `,
    "src/tail.ts": 'db.exec("CREATE TABLE t(id); DELETE FROM items;");',
    "src/mix.ts": 'db.query("SELECT name FROM sqlite_schema UNION SELECT id FROM items");',
    "src/alias.ts": 'const handle = db; const query = handle.query; query(statement).values();',
    "src/other.ts": 'function f(conn: Database, text:string) { conn["prepare"](text).run(); }',
    "src/variable.ts": 'const stmt = sqlText; db.run(stmt, [id]);',
    "src/ddl.ts": 'db.exec(\`CREATE TABLE \${input}(id)\`);',
    "packages/database/index.ts": 'db.query("SELECT * FROM items");',
    "packages/database/side.ts": 'db.run("UPDATE items SET id=1");',
    "packages/other/read.ts": 'db.query<Row, []>("SELECT * FROM items").values();',
  });
  expect(c.WR09.detail).not.toContain("install.ts");
  for (const path of ["tail","mix","alias","other","variable","ddl","index","side","read"])
    expect(c.WR09.detail).toContain(path + ".ts");
});

test("an upgrade can reuse catalog DDL but cannot smuggle in a query or dynamic match", async () => {
  const sample = (sql: string, pattern: string) => inspect({
    "src/db/catalog.sql": "-- Operation storage\n" + sql + "\n-- End operation storage",
    "src/db/operation-upgrade.ts": 'import { readFileSync } from "node:fs";\n' +
      'const catalog = readFileSync(new URL("./catalog.sql", import.meta.url), "utf8");\n' +
      'const storage = catalog.match(' + pattern + ')?.[1]; db.exec(storage);',
  });
  const pattern = String(/-- Operation storage([\s\S]*?)-- End operation storage/);
  const schema = "CREATE TABLE operations(receipt INTEGER PRIMARY KEY);";
  expect((await sample(schema, pattern)).WR09.pass).toBe(true);
  expect((await sample(schema, "arbitrary")).WR09.pass).toBe(false);
  expect((await sample("DELETE FROM operations;", pattern)).WR09.detail).toContain("operation-upgrade.ts");
});

test("catalog installation permits only the exact version seed beside its table", async () => {
  const marker = "INSERT INTO operation_cutover VALUES (1);";
  const schema = "CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT;\n" + marker;
  const catalog = (sql: string) => inspect({
    "src/db/catalog.sql": sql,
    "src/db.ts": 'const schema = readFileSync(new URL("./db/catalog.sql", import.meta.url), "utf8"); db.exec(schema);',
  });
  expect((await catalog(schema)).WR09.pass).toBe(true);
  for (const invalid of [marker, schema.replace("(1)", "(2)"), schema + "DELETE FROM jobs;"]) {
    const result = await catalog(invalid);
    expect(result.WR09.detail).toContain("src/db.ts");
    expect(result.WR09.detail).toContain("src/db/catalog.sql");
  }
});

test("only structural fragments enter raw; ordinary tagged interpolation stays bound", async () => {
  const c = await inspect({
    "src/good.ts": `
      const relation = (kind:"movie"|"tv") => \`(SELECT id FROM \${kind}_keys)\`;
      typedAll(db,sql<Row>\`SELECT id FROM \${sql.raw(relation("tv"))} WHERE id=\${id} AND name GLOB '?'\`);
      typedRun(db,dbSql.updateTable("items").set({name}).where("id","=",id));
    `,
    "src/string.ts": 'typedAll(db, sql.raw("SELECT id FROM items"));',
    "src/concatenation.ts": 'const query = "SELECT * FROM items WHERE id=" + input; typedGet(db,sql.raw(query));',
    "src/value.ts": 'function f(value: string) { return sql\`SELECT * FROM items WHERE id=\${sql.raw(value)}\`; }',
    "src/helper.ts": 'const fragment = (value:string) => \`id=\${value}\`; sql.raw(fragment(request.id));',
    "src/binding.ts": 'typedAll(db, sql<Row>\`SELECT * FROM items WHERE id=?1\`);',
    "src/alias.ts": 'import {sql as query} from "@podible/database"; const escape = query.raw; escape(input);',
    "src/literal.ts": 'sql.lit(input);',
    "src/compiled.ts": 'typedGet(db, {sql: query, parameters: []});',
    "src/wrapper.ts": 'typedGet(db, sql`${sql.raw("SELECT id FROM items")}`);',
    "src/quoted.ts": "typedGet(db, sql`SELECT * FROM items WHERE name='${input}'`);",
  });
  expect(c.WR10.detail).not.toContain("good.ts");
  for (const path of ["string","concatenation","value","helper","binding","alias","literal","compiled","wrapper","quoted"])
    expect(c.WR10.detail).toContain(path + ".ts");
});
