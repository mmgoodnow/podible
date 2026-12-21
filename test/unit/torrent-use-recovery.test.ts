import { forRegistration } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import bencode from "bencode";
import { initializeApplication } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { downloadAddId, withRegistrationLock } from "../../src/media/torrent-use";
import { inspectMetainfo } from "../../src/media/metainfo";
import { commitRegistration } from "../../src/media/transfer-manager";
import { withExecutionEffects } from "../../src/runtime/execution-effects";

function fixture() {
  const db = new Database(":memory:"); initializeApplication(db);
  const metainfo = bencode.encode({ info: { name: "sample", length: 1, "piece length": 16384, pieces: Buffer.alloc(20) } });
  const repo = testStores(db), ref = { clientId: `transmission:${randomUUID()}`, infoHash: inspectMetainfo(metainfo).infoHash };
  const scope = { jobId: 1, runId: randomUUID(), stepName: "add", signal: new AbortController().signal };
  const users = () => repo.registrations.state(ref).users;
  const identity = { clientId: ref.clientId, nativeId: ref.infoHash };
  function register(store: TestStores, sibling: number, add?: () => Promise<never>) {
    return commitRegistration(forRegistration(store), {
      identity, operationId: downloadAddId(ref, "TV", sibling, "sample"),
      mode: "download", location: { rootId: "tv", relativePath: "sample" }, metainfo: () => metainfo,
      prior: add ? "fresh" : identity, requirePriorHold: true,
      client: { id: ref.clientId, ensureAdded: add ?? (async () => { throw Error("Unexpected add"); }) },
      assertActive() {}, bind() {},
    });
  }
  return { db, repo, ref, scope, users, register };
}

test("durable retries and a new repository instance reconcile the original admission rather than exhausting 128 tokens", async () => {
  const f = fixture();
  try {
    for (let index = 0; index < 130; index++) {
      await expect(withExecutionEffects(f.scope, () => f.register(testStores(f.db), 1, async () => {
        throw new Error("uncertain engine acknowledgement");
      }))).rejects.toThrow("uncertain engine acknowledgement");
      expect(f.users()).toHaveLength(1);
    }
    await withExecutionEffects(f.scope, () => f.register(f.repo, 1));
    expect(f.users()).toEqual([]);
  } finally { f.db.close(); }
});

test("an add can reconcile across checkpoints; a rolled-back binding or another generation cannot clear it", async () => {
  const f = fixture();
  try {
    const begin = () => {
      const id = downloadAddId(f.ref, "TV", 17, "acquisition-17-1");
      const token = f.repo.jobs.transaction(() => f.repo.registrations.admit(f.ref,id));
      return () => f.repo.jobs.transaction(() => f.repo.registrations.release(f.ref,token));
    };
    await withExecutionEffects(f.scope, begin);
    await withExecutionEffects({ ...f.scope, runId: randomUUID() }, () => begin()());
    expect(f.users()).toHaveLength(1);
    await withExecutionEffects({ ...f.scope, stepName: "adding" }, () => {
      const acknowledge = begin();
      expect(() => f.repo.jobs.transaction(() => { acknowledge(); throw new Error("rollback"); })).toThrow("rollback");
      expect(f.users()).toHaveLength(1);
      f.repo.jobs.transaction(acknowledge);
    });
    expect(f.users()).toEqual([]);
  } finally { f.db.close(); }
});

test("siblings and cancelled generations never clear each other's uncertain effects", async () => {
  const f = fixture();
  try {
    await withExecutionEffects(f.scope, () => Promise.all([0, 1].map(index =>
      expect(f.register(f.repo, index, async () => { throw new Error("uncertain"); })).rejects.toThrow("uncertain"))));
    expect(f.users()).toHaveLength(2);
    await expect(withExecutionEffects({ ...f.scope, runId: randomUUID() }, () => f.register(f.repo, 0)))
      .rejects.toThrow("Missing original download admission");
    expect(f.users()).toHaveLength(2);
    await withExecutionEffects(f.scope, () => Promise.all([0, 1].map(index => f.register(f.repo, index))));
    expect(f.users()).toEqual([]);
  } finally { f.db.close(); }
});

test("registration recursion throws and releases the mutex while leaving uncertain admission fenced", async () => {
  const f = fixture();
  try {
    await expect(withExecutionEffects(f.scope, () => withRegistrationLock(f.ref,
      () => f.register(f.repo, 1, () => withRegistrationLock(f.ref, async () => { throw Error("Unexpected reentry"); })))))
      .rejects.toThrow("Recursive");
    expect(f.users()).toHaveLength(1);
    await withExecutionEffects(f.scope, () => withRegistrationLock(f.ref, () => f.register(f.repo, 1)));
    expect(f.users()).toEqual([]);
  } finally { f.db.close(); }
});
