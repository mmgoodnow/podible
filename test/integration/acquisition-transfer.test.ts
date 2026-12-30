import { bindSampleReads } from "../../src/runtime/rpc/streams";
import { registerVideo } from "../fixtures/video-state";
import {
  forBookDownloadClient, forMovieAdmission, forReadBookTransfers,
} from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { queueMovieAcquisition } from "../../src/movies/service";
import { testStores } from "../fixtures/stores";
import { type canWatchTransfer, readBookTransfers, readTransfer, transferSamples } from "../../src/runtime/acquisition-transfer";
import { transferIntervalMs } from "../../src/runtime/acquisition-transfer-contracts";
import type { AdminTransmissionReader } from "../../src/runtime/admin-torrents";
import { fixtureMovie } from "../fixtures/movie-services";
import { recording } from "../fixtures/three-volumes";
import { bookDownloadClient } from "../../src/media/book-torrents";
import { enrichLibraryBookProgress } from "../../src/application/progress";
import { adminWebRouter } from "../../src/rpc/admin-web-router";

// Neither the authorization check nor the subscription may acquire request writers.
type Watch = Parameters<typeof canWatchTransfer>[0];
type Sample = Parameters<typeof readTransfer>[0];
type NoExtraMethods<T extends never> = T;
export type TransferReadBoundary = NoExtraMethods<
  | Exclude<keyof Watch, "catalog" | "movies" | "tv">
  | Exclude<keyof Sample, "activeBookDownloads" | "bookTorrents" | "bookReleases" | "releaseHealth"
    | "progress" | "readSettings" | "movies" | "tv">
  | Exclude<keyof Watch["catalog"], "getBookRow" | "claims">
  | Exclude<keyof Watch["movies"], "requestById">
  | Exclude<keyof Watch["tv"], "publishedEpisodeIds" | "showRequests">
  | Exclude<keyof Sample["movies"], "requestById" | "latestAcquisition" | "latestTransferStage" | "downloads">
  | Exclude<keyof Sample["tv"], "showDownloadingAcquisitions" | "downloadBindings">
  | Exclude<keyof Sample["bookTorrents"], "get" | "members">
  | Exclude<keyof Sample["bookReleases"], "get">
  | Exclude<keyof Sample["releaseHealth"], "assertEligible">
>;

test("one book writer reports distinct registrations and drops a sample if any part changes", async () => {
  using f = recording();
  const {repo,client,parts} = f;
  const bookId = f.book.id;
  const {receipt:writer} = f.queue([0,1,2]);
  expect(repo.jobs.readBookActivity(bookId)).toMatchObject({activeDownload:false,activeAcquisition:true});
  expect(await f.tick()).toBe(true);
  expect(f.op(0)).toMatchObject({stage:"run",status:"waiting"});
  f.expectGroup();
  for (const [position,part] of parts.entries()) {
    expect(f.job(position).id).toBe(writer);
    Object.assign(client.records.get(part.infoHash)!.snapshot,{state:"downloading",bytesDone:5,
      sizeBytes:10*(position+1),downloadBytesPerSecond:1});
  }
  expect(repo.jobs.readBookActivity(bookId)).toMatchObject({activeDownload:true,activeAcquisition:true});
  const sample = () => readTransfer(bindSampleReads(repo.db, repo.jobs),{media:"book",id:bookId},null,client);
  expect(await sample()).toEqual({bytesDone:15,sizeBytes:60,bytesPerSecond:3,etaSeconds:25});
  const book = repo.catalog.getBook(bookId)!;
  const progress = await enrichLibraryBookProgress(book, id => readBookTransfers(forReadBookTransfers(repo), id, () => bookDownloadClient(forBookDownloadClient(repo), client)));
  expect(progress.fullPseudoProgress).toBe(18.75);
  const ops = await rpcContext(repo, rpcToken(repo, "admin"), {
    bookTorrentClient: client, providers: { "admin-web": { transmission: null } },
  }).execute(adminWebRouter.routes.ops, {});
  expect(ops.downloads.map(d => [d.job.id,d.telemetry,d.sizeBytes])).toEqual([[writer,"live",10],[writer,"live",20],[writer,"live",30]]);
  const first = client.records.get(parts[0]!.infoHash)!.snapshot;
  const location = first.location;
  first.location = {...location,relativePath:"release-"+"0".repeat(64)};
  expect(await sample()).toBeNull();
  first.location = location;
  const inspect = client.inspect.bind(client);
  let changed = 0;
  client.inspect = async ref => {
    const result = await inspect(ref);
    if (ref.nativeId === parts[2]!.infoHash)
      changed += f.db.run("UPDATE lifecycle_transfers SET offer_key='changed' WHERE native_id=?",[parts[0]!.infoHash]).changes;
    return result;
  };
  expect(await sample()).toBeNull();
  expect(changed).toBe(1);
});

test("movie transfer samples stay scoped to an owned active download, dedupe subscribers, and stop on revocation", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db), root = await realpath(await mkdtemp(join(tmpdir(), "podible-transfer-")));
  const abort = new AbortController();
  try {
    const owner = repo.identity.upsertUser({ provider: "local", providerUserId: "transfer-owner", username: "Owner" });
    const other = repo.identity.upsertUser({ provider: "local", providerUserId: "transfer-other", username: "Other", isAdmin: true });
    repo.identity.createSession(owner.id, hashSessionToken("transfer-owner"), null, "app");
    repo.identity.createSession(other.id, hashSessionToken("transfer-other"), null, "app");
    const settings = repo.settings.ensureSettings();
    settings.movies.managedRoot = root;
    repo.settings.updateSettings(settings);
    const request = repo.movies.request(owner.id, fixtureMovie, defaultVideoQualityPolicy);
    const batch = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
    const clientId = "transmission:11111111-1111-4111-8111-111111111111", hash = "a".repeat(40);
    const directory = join(root, "downloads", "actual");
    await mkdir(directory, { recursive: true });
    registerVideo(repo.movies, batch.id, { clientId, nativeId: hash }, { rootId: "movies", relativePath: "actual" }, "selected");
    registerVideo(repo.movies, batch.id, { clientId, nativeId: "b".repeat(40) }, { rootId: "movies", relativePath: "old" }, "old");
    repo.movies.decision(batch.id, { selection: { offerKey: "selected" } });
    repo.movies.event(request.targetId, batch.id, "fixture:download", "downloading", "Fixture");
    const scope = { media: "movie" as const, id: request.requestId };
    let calls = 0, done = 0;
    const reader: AdminTransmissionReader = { clientId, rpc: { async call(method, args) {
      calls++;
      expect(method).toBe("torrent-get");
      expect(args?.ids).toEqual([hash]);
      return { torrents: [{ hashString: hash, labels: ["Podible Movies"], downloadDir: directory, status: 4,
        leftUntilDone: 100 - done, sizeWhenDone: 100, rateDownload: done ? 2 : 0, error: 0, errorString: "not public" }] };
    } } };
    const handler = createPodibleFetchHandler(repo.db, Date.now(), null, { acquisitionTransmission: reader });
    const url = `http://fixture.invalid/api/trpc/acquisition.transfer?${new URLSearchParams({ input: JSON.stringify(scope) })}`;
    for (const [token, error] of [[null, "UNAUTHORIZED"], ["transfer-other", "FORBIDDEN"]] as const) {
      const response = await handler(new Request(url, { headers: token ? { Authorization: `Bearer ${token}` } : {} }));
      expect(await response.text()).toContain(error);
    }
    expect(calls).toBe(0);
    const alive = () => !!repo.identity.getSessionByTokenHash(hashSessionToken("transfer-owner"));
    const reads = bindSampleReads(repo.db, repo.jobs);
    const stream = transferSamples(reads, scope, alive, abort.signal, reader);
    const second = transferSamples(reads, scope, alive, abort.signal, reader);
    const zero = { sample: { bytesDone: 0, sizeBytes: 100, bytesPerSecond: 0, etaSeconds: null } };
    expect((await stream.next()).value).toEqual(zero);
    expect((await second.next()).value).toEqual(zero);
    expect(calls).toBe(1);
    done = 62;
    const next = await Promise.all([stream.next(), Bun.sleep(transferIntervalMs + 25)]);
    expect(next[0].value).toEqual({ sample: { bytesDone: 62, sizeBytes: 100, bytesPerSecond: 2, etaSeconds: 19 } });
    expect(calls).toBe(2);
    expect(repo.operations.cancel("acquisition:movie:" + batch.id)).toBe(true);
    expect(await readTransfer(bindSampleReads(repo.db, repo.jobs), scope, reader)).toBeNull();
    expect(calls).toBe(2);
    repo.jobs.transaction(() => { db.query("DELETE FROM sessions WHERE token_hash=?").run(hashSessionToken("transfer-owner")); });
    expect((await second.next()).done).toBe(true);
  } finally { abort.abort(); await rm(root, { recursive: true, force: true }); }
}, 16_000);
