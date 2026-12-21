import { forSettingsRead, forStateWrite, forTorrentRetirement } from "./inputs";
import { application } from "./application";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { testStores, type TestStores } from "./stores";
import { stewardshipBinding, type StewardshipConnection } from "../../src/media/torrent-stewardship";
import { MINIMUM_SEED_SECONDS } from "../../src/media/torrent-stewardship-types";
import { recordRetirementEvidence, retirementDigest } from "../../src/media/torrent-retirement-evidence";
import { daemonRemovalProof, type RetirementDaemon, type RetirementDaemonSnapshot } from "../../src/media/torrent-retirement-transmission";
import { TorrentRetirement } from "../../src/media/torrent-retirement";
import { claimMaintenance } from "./pressure";
import { retirementSweep } from "./retirement-sweep";

export const retirementFixtureSecret = "must-not-persist-private-tracker-passkey";
export const retirementFixtureClient = "transmission:11111111-1111-4111-8111-111111111111";
export const retirementFixtureHash = "a".repeat(40);
export async function retirementFixture(options: { offerKey?: string; frozenSeedSeconds?: number; testBook?: boolean; converted?: boolean; freshEvidence?:boolean } = {}) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "torrent-retirement-")));
  const db = application(path.join(root, "domain.sqlite"), options.converted ? "converted" : "fresh");
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings(); settings.libraryRoot = root; repo.settings.updateSettings(settings);
  const admin = options.testBook ? repo.identity.upsertUser({ provider: "local", providerUserId: "test", username: "Fixture", isAdmin: true }) : null;
  const book = repo.catalog.createBook({ title: "Deleted source owner", author: "Fixture", addedByUserId: admin?.id ?? null });
  if (admin) repo.jobs.transaction(() => repo.testRequests.mark("book", book.id, book.id, admin.id));
  const downloadRoot = path.join(root, ".podible", "downloads"), directory = path.join(downloadRoot, retirementFixtureHash);
  const token = randomUUID(); await fs.mkdir(directory, { recursive: true });
  await fs.writeFile(path.join(downloadRoot, ".podible-content.json"), JSON.stringify({ id: token }));
  await fs.writeFile(path.join(directory, ".podible-book-torrent.json"), JSON.stringify({ rootToken: token, clientId: retirementFixtureClient, infoHash: retirementFixtureHash }));
  const retainedFile = path.join(directory, "keep.m4b"); await fs.writeFile(retainedFile, "seed data must survive");
  repo.bookTorrents.reserve({ offerKey: options.offerKey, infoHash: retirementFixtureHash, bookId: book.id,
    clientId: retirementFixtureClient, rootPath: downloadRoot, rootToken: token,
    layout: [{ path: path.basename(retainedFile), size: (await fs.stat(retainedFile)).size }] });
  if (!admin) db.query("DELETE FROM books WHERE id=?").run(book.id);
  const binding = stewardshipBinding(forSettingsRead(repo), "books", { ...repo.bookTorrents.get(retirementFixtureHash)! }, retirementFixtureClient)!;
  let now = Date.parse("2026-11-04T12:00:00Z");
  const stats = () => [0, 1].map((index) => ({ id: index + 1, announce: `https://tracker${index}.invalid/${retirementFixtureSecret}/announce`,
    isBackup: index === 1, hasAnnounced: true, lastAnnounceSucceeded: false, lastAnnounceTimedOut: false,
    lastAnnounceTime: Math.floor(now / 1000), lastAnnounceResult: "Unregistered torrent" }));
  let record: RetirementDaemonSnapshot["record"] = { id: 7, hashString: retirementFixtureHash, downloadDir: directory, labels: ["Podible Books"],
    status: 6, leftUntilDone: 0, secondsSeeding: options.frozenSeedSeconds ?? MINIMUM_SEED_SECONDS, totalSize: 22, sizeWhenDone: 22, haveValid: 22, haveUnchecked: 0,
    error: 2, trackerStats: stats() };
  for (let index = 0; !options.freshEvidence && index < 3; index++) {
    if (index) now += 15 * 60_000;
    record.trackerStats = stats(); record.secondsSeeding = options.frozenSeedSeconds ?? MINIMUM_SEED_SECONDS + index * 900;
    recordRetirementEvidence(forStateWrite(repo), { bindingKey: binding.key, bindingDigest: binding.bindingDigest,
      observedAt: new Date(now).toISOString(), ownershipVerified: true, complete: true, actualSeedSeconds: record.secondsSeeding, trackerStats: record.trackerStats });
  }
  const controller = new AbortController();
  let loseAck = false, rejectBeforeEffect = false, readHook: (() => void) | undefined;
  let reads = 0, removes = 0;
  const identities = { identityDigest: retirementDigest("private fixture identity"), sessionDigest: retirementDigest("private fixture session") };
  const daemon: RetirementDaemon = { clientId: retirementFixtureClient,
    async read() { if (db.inTransaction) throw new Error("Network read under SQLite writer"); reads++; readHook?.(); return { clientId: retirementFixtureClient, ...identities, record: structuredClone(record) }; },
    async removeRecord(binding, snapshot, _obligation, beforeSend) {
      if (db.inTransaction) throw new Error("Network removal under SQLite writer");
      beforeSend(daemonRemovalProof(binding,snapshot,now)!);
      removes++;
      const intent = db.query(`SELECT key FROM lifecycle_removals
        WHERE json_extract(value_json,'$.bindingKey')=? AND json_extract(value_json,'$.phase')='dispatching'
          AND key=json_extract(value_json,'$.operationId')`).get(binding.key);
      if (!intent) throw new Error("Intent was not durable before removal");
      if (rejectBeforeEffect) { rejectBeforeEffect = false; throw new Error("No acknowledgement before effect"); }
      record = null;
      if (loseAck) { loseAck = false; throw new Error("Lost acknowledgement after effect"); }
    },
  };
  const adapters = { daemon, now: () => now, readIdentityDigest: () => identities.identityDigest };
  const service = new TorrentRetirement(forTorrentRetirement(repo), adapters);
  const job = repo.jobs.createJob({ type: "torrent_stewardship_collect", maxAttempts: 1 });
  // Isolated service fault tests need a real claim, but scheduler tests must
  // leave the initial job unclaimed. Rebind that same claim after reopening.
  let claim: ReturnType<typeof claimMaintenance> | undefined;
  function bind(owner: TestStores) {
    claim ??= claimMaintenance(repo, job.id, controller.signal);
    const { activeLocks, active, key } = claim(owner);
    return { activeLocks, ctx: { active, key } };
  }
  let unit: ReturnType<typeof bind> | undefined;
  const domain = () => unit ??= bind(repo);
  const locator = { source: "books" as const, clientId: retirementFixtureClient, infoHash: retirementFixtureHash };
  const connection: StewardshipConnection = { clientId: retirementFixtureClient, async get(ids) {
    if (db.inTransaction) throw new Error("Collector read under SQLite writer");
    return { torrents: record && ids.includes(record.hashString) ? [structuredClone(record)] : [] };
  } };
  return { root, db, repo, binding, retainedFile, daemon, connection, adapters, service, job: { id: job.id }, locator,
    get ctx() { return domain().ctx; },
    get activeLocks() { return domain().activeLocks; },
    rebind: (owner: TestStores) => bind(owner).ctx,
    sweep: (source: "books" | "screen", owner = { db, repo }) =>
      retirementSweep(owner, source, adapters, owner.repo.jobs.getJobStatus(job.id) === "queued" ? job.id : undefined),
    ref: { clientId: retirementFixtureClient, infoHash: retirementFixtureHash },
    readCount: () => reads, removeCount: () => removes, now: () => now, record: () => record,
    loseAck: () => { loseAck = true; }, rejectBeforeEffect: () => { rejectBeforeEffect = true; },
    setRecord: (value: typeof record) => { record = value; }, setNow: (value:number) => { now = value; }, identities,
    setReadHook: (value: typeof readHook) => { readHook = value; }, setActive: (value: boolean) => { if (!value) controller.abort(new Error("Fixture execution cancelled")); },
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
