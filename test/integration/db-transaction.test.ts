import { forRegistration } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { startJobs } from "../../src/runtime/persistence/jobs";
import { movies, tv } from "../../src/runtime/persistence/video";
import bencode from "bencode";
import { inspectMetainfo } from "../../src/media/metainfo";
import { commitRegistration } from "../../src/media/transfer-manager";
import type { SyncTransactionCallback } from "../../src/db-transaction";

async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-shared-transaction-"));
  const filename = path.join(root, "app.sqlite"), db = openDatabase(filename), writer = new Database(filename);
  writer.exec("PRAGMA busy_timeout=1");
  return { db, writer, async close() { writer.close(); db.close(); await rm(root, { recursive: true, force: true }); } };
}

for (const domain of ["books", "movies", "tv"] as const) test(`${domain} transaction helper reserves writer before reads and rejects thenables`, async () => {
  const f = await fixture(); let guards = 0;
  try {
    const guard = () => { guards++; };
    const repo = domain === "books" ? startJobs(f.db, guard) : domain === "movies" ? movies(f.db, guard) : tv(f.db, guard);
    repo.transaction(() => {
      f.db.query("SELECT count(*) FROM app_state").get();
      expect(() => f.writer.query("INSERT INTO app_state VALUES('competitor','true','fixture')").run()).toThrow("database is locked");
      f.db.query("INSERT INTO app_state VALUES('owner','true','fixture')").run();
    });
    expect(guards).toBe(1);
    const invalid = (() => {
      f.db.query("INSERT INTO app_state VALUES('rollback','true','fixture')").run();
      return { then() {} };
    }) as unknown as SyncTransactionCallback<number>;
    expect(() => repo.transaction(invalid)).toThrow("thenables");
    expect(f.db.query("SELECT 1 FROM app_state WHERE key='rollback'").get()).toBeNull();
    f.writer.query("INSERT INTO app_state VALUES('after-commit','true','fixture')").run();
    expect(f.db.inTransaction).toBe(false);
  } finally { await f.close(); }
});

test("registration uses IMMEDIATE for admission and binding but releases SQL ownership during client I/O", async () => {
  const f = await fixture();
  try {
    const metainfo = bencode.encode({ info: { name: "sample", length: 1, "piece length": 16384, pieces: Buffer.alloc(20) } });
    const identity = { clientId: `transmission:${randomUUID()}`, nativeId: inspectMetainfo(metainfo).infoHash };
    const phases: string[] = [];
    const repo = testStores(f.db, () => {
      if (!f.db.inTransaction) return;
      expect(() => f.writer.query("INSERT INTO app_state VALUES('competitor','true','fixture')").run()).toThrow("database is locked");
    });
    await commitRegistration(forRegistration(repo), {
      identity, operationId: randomUUID(), prior: "fresh", mode: "download",
      location: { rootId: "tv", relativePath: "sample" }, metainfo: () => metainfo,
      assertActive() {},
      pin() { expect(f.db.inTransaction).toBe(true); phases.push("pin"); },
      client: { id: identity.clientId, async ensureAdded() {
        expect(f.db.inTransaction).toBe(false);
        await Bun.sleep(1);
        f.writer.query("INSERT INTO app_state VALUES('outside-sql','true','fixture')").run();
        phases.push("add");
        return identity;
      } },
      bind() { expect(f.db.inTransaction).toBe(true); phases.push("bind"); },
    });
    expect(phases).toEqual(["pin", "add", "bind"]);
    expect(f.db.query("SELECT 1 FROM app_state WHERE key='competitor'").get()).toBeNull();
    expect(f.db.inTransaction).toBe(false);
  } finally { await f.close(); }
});
