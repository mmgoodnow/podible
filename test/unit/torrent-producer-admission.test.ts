import { forCreateOrphanRetirementFence, forSettingsRead } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { bookFiles } from "../fixtures/book-transfer";
import { forRegistration } from "../fixtures/inputs";
import { reservedAddId, settleRegistration, withRegistrationLock } from "../../src/media/torrent-use";
import { withExecutionEffects } from "../../src/runtime/execution-effects";
import { mutexDiagnostics } from "../../src/runtime/keyed-mutex";
import { createOrphanRetirementFence } from "../../src/media/torrent-retirement-admission";
import { stewardshipBinding } from "../../src/media/torrent-stewardship";
import { MockBookTorrentClient } from "../mocks/book-torrents";

async function producerFixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "torrent-use-")));
  const db = new Database(":memory:"); initializeApplication(db);
  const repo = testStores(db), settings = repo.settings.ensureSettings(); settings.libraryRoot = root; repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "Admission", author: "Fixture" });
  const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"), "transmission:11111111-1111-4111-8111-111111111111");
  const metainfo = bencode.encode({ info: { name: "book.mp3", length: 4, "piece length": 16384, pieces: Buffer.alloc(20) } });
  const states = () => (db.query("SELECT value_json FROM lifecycle_admissions").all() as { value_json: string }[])
    .map(row => JSON.parse(row.value_json));
  const {binding,ref,location} = await bookFiles(repo,root,book.id,metainfo,client);
  const key = {clientId:client.id,infoHash:ref.nativeId};
  // The historical registration journal still guards retirement for
  // imported transfers. Drive each operation explicitly in these tests.
  const hold = (runId:string, first:boolean) => withExecutionEffects(
    { jobId: book.id, runId, stepName: "register", signal: new AbortController().signal },
    () => withRegistrationLock(key,async () => {
      const operationId = reservedAddId(key,"book-add:audio");
      const token = repo.jobs.transaction(() => repo.registrations.admit(key,operationId));
      if (first) await client.ensureAdded({metainfo,location});
      const observed = await client.inspect(ref);
      settleRegistration(forRegistration(repo),key,observed.ref,{token,operationId,bind() {}});
      return binding;
    }),
  );
  const add = (runId:string = randomUUID()) => hold(runId,true);
  const observe = (runId:string = randomUUID()) => hold(runId,false);
  const fence = createOrphanRetirementFence(forCreateOrphanRetirementFence(repo), { globalMaintenanceHeld: () => true, readIdentityDigest: () => "a".repeat(64) });
  return { repo, book, client, settings, states, add, observe, fence,
    binding: (hash: string) => stewardshipBinding(forSettingsRead(repo), "books", { ...repo.bookTorrents.get(hash)! }, client.id)!,
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("a lost add reply keeps retirement blocked even after another run observes the torrent", async () => {
  const s = await producerFixture();
  try {
    s.client.beforeAdd = () => expect(s.states()[0]!.users).toHaveLength(1);
    s.client.failAddReplyOnce = true;
    await expect(s.add()).rejects.toThrow("Lost add acknowledgment");
    expect(s.states()[0]!.users).toHaveLength(1);
    const ambiguous = structuredClone(s.states()[0]!.users[0]);
    s.client.beforeAdd = () => { throw new Error("Repeated add after lost reply"); };
    const inspect = s.client.inspect.bind(s.client);
    let observed = false;
    s.client.inspect = async ref => {
      observed = true;
      const users = s.states()[0]!.users;
      expect(users).toHaveLength(2);
      expect(new Set(users.map((user: { token: string }) => user.token)).size).toBe(2);
      expect(new Set(users.map((user: { operationId: string }) => user.operationId)).size).toBe(2);
      return inspect(ref);
    };
    const row = await s.observe();
    expect(observed).toBe(true);
    expect(s.states()[0]!.users).toEqual([ambiguous]);
    expect(s.states()[0]!.useRevision).toBeGreaterThan(1);
    expect(s.repo.catalog.deleteBook(s.book.id)).toBe(true);
    const binding = s.binding(row.info_hash), snapshot = s.fence.inspect(binding);
    expect(snapshot).toMatchObject({ completeInventory: true, domainBindings: 0, activeConsumers: 1 });
    expect(() => s.fence.claim(binding, randomUUID(), snapshot)).toThrow("zero-use proof");
    expect(s.client.adds).toHaveLength(1);
    expect(s.client.resumes).toEqual([]);
    expect(s.client.controls).toEqual([]);
  } finally { await s.close(); }
});

test("the original run reconciles a lost add reply without another add or early resume", async () => {
  const s = await producerFixture();
  try {
    const run = randomUUID();
    s.client.failAddReplyOnce = true;
    await expect(s.add(run)).rejects.toThrow("Lost add acknowledgment");
    const users = s.states()[0]!.users;
    expect(users).toHaveLength(1);
    s.client.beforeAdd = () => { throw new Error("Repeated add during recovery"); };
    const inspect = s.client.inspect.bind(s.client);
    const observations: string[] = [];
    s.client.inspect = async ref => {
      expect(s.states()[0]!.users).toEqual(users);
      observations.push(ref.nativeId);
      return inspect(ref);
    };
    const row = await s.observe(run);
    expect(observations).toContain(row.info_hash);
    expect(s.states()[0]!.users).toEqual([]);
    expect(s.client.adds).toEqual([row.info_hash]);
    expect(s.client.resumes).toEqual([]);
    expect(s.client.controls).toEqual([]);
  } finally { await s.close(); }
});

test("same-book registrations serialize and block retirement after deletion until the second observation commits", async () => {
  const s = await producerFixture();
  const gateA = Promise.withResolvers<void>(), gateB = Promise.withResolvers<void>();
  const enteredA = Promise.withResolvers<void>(), enteredB = Promise.withResolvers<void>();
  const pending: Promise<unknown>[] = [];
  try {
    const original = s.client.inspect.bind(s.client);
    let calls = 0, adds = 0;
    s.client.beforeAdd = () => { adds++; };
    s.client.inspect = async input => {
      if (++calls === 1) { enteredA.resolve(); await gateA.promise; }
      else { enteredB.resolve(); await gateB.promise; }
      return original(input);
    };
    const runA = randomUUID(), runB = randomUUID();
    const a = s.add(runA);
    pending.push(a);
    await Promise.race([enteredA.promise, a]);
    const [userA] = s.states()[0]!.users;
    const b = s.observe(runB);
    pending.push(b);
    // Preparation may yield before joining the lock. Keep A blocked until B queues.
    const deadline = performance.now() + 1000;
    while (!mutexDiagnostics().some(lock => lock.kind === "registration" && lock.waiters > 0) &&
        performance.now() < deadline) await Bun.sleep(1);
    expect(mutexDiagnostics()).toContainEqual(expect.objectContaining({
      kind: "registration", owner: expect.objectContaining({ runId: runA }),
      waiting: [expect.objectContaining({ runId: runB })],
    }));
    expect(s.states()[0]!.users).toEqual([userA]);
    gateA.resolve();
    const row = await a;
    await Promise.race([enteredB.promise, b]);
    const users = s.states()[0]!.users;
    expect(users).toHaveLength(1);
    expect(users[0].token).not.toBe(userA.token);
    expect(users[0].operationId).not.toBe(userA.operationId);
    expect(s.repo.catalog.deleteBook(s.book.id)).toBe(true);
    const binding = s.binding(row.info_hash), before = s.fence.inspect(binding);
    expect(before).toMatchObject({ completeInventory: true, domainBindings: 0, activeConsumers: 1 });
    expect(() => s.fence.claim(binding, randomUUID(), before)).toThrow("zero-use proof");
    gateB.resolve();
    expect(await b).toEqual(row);
    expect(s.states()[0]!.users).toHaveLength(0);
    const after = s.fence.inspect(binding), operation = randomUUID();
    expect(after).toMatchObject({ completeInventory: true, domainBindings: 0, activeConsumers: 0 });
    const claim = s.fence.claim(binding, operation, after);
    s.repo.catalog.createBook({ title: "New demand", author: "Fixture" });
    await expect(s.observe()).rejects.toThrow(/retir/i);
    expect(() => s.repo.settings.updateSettings(s.settings)).toThrow("unresolved");
    s.fence.finish(binding, operation, claim, "retired");
    s.repo.settings.updateSettings(s.settings);
    await expect(s.observe()).rejects.toThrow(/retir/i);
    expect(adds).toBe(1);
    expect(s.client.resumes).toEqual([]);
    expect(s.client.adds).toHaveLength(1);
    expect(s.client.controls).toEqual([]);
  } finally {
    gateA.resolve(); gateB.resolve(); await Promise.allSettled(pending); await s.close();
  }
});
