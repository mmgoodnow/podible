import { forBookAdmission } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import * as service from "../../src/library/service";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { model } from "../fixtures/model";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test("returning demand resumes an externally paused book after withdrawal and eleven minutes of downtime", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "book-resume-")));
  const path = join(root, "app.sqlite");
  const settings = defaultSettings({ libraryRoot: root });
  settings.agents.apiKey = "fixture";
  const reviewer = model([{primaryQuery:"Fixture Author",alternateQuery:null},
    {selections:[{parts:[0]}],confidence:1,reason:"Complete audiobook"}]);
  const client = new MockBookTorrentClient(join(root, ".podible", "downloads"));
  let db = openDatabase(path);
  const tick = () => operationDispatcher({ db, getSettings: () => settings,
    modelProvider:reviewer.provider, bookTorrentClient: client, downloadNetworkAvailable: async () => true })();
  try {
    const repo = testStores(db);
    const book = repo.catalog.createBook({ title: "Fixture", author: "Author" });
    const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
    repo.catalog.recordRequest(book.id, reader.id);
    const offer = { provider: "fixture", providerGuid: "book", url: "https://fixture.invalid/book" };
    repo.registrationCache.put({ ...offer, key: torrentCacheKeyFor(offer), torrentBytes: bookTorrentMetainfo("book.mp3") });
    using search = spyOn(service,"runSearchBatch").mockResolvedValue({results:[{
      ...offer, guid:offer.providerGuid, title:"Fixture Author English Audiobook MP3", mediaType:"audio",
      seeders:10, leechers:0, sizeBytes:100, infoHash:null, raw:{},
    }], failures:[]});
    const {acquisitionId} = service.admitBookFormats(forBookAdmission(repo),book.id,["audio"]);
    const jobId = repo.jobs.acquisitionReceipt(acquisitionId!);
    const id = repo.jobs.getJobExecution(jobId)!.run_id;
    expect(await tick()).toBe(true);
    const hash = repo.bookReleases.forBook(book.id)[0]!.info_hash;
    const snapshot = client.records.get(hash)!.snapshot;
    expect(repo.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
    expect(client.controls).toEqual([]);
    Object.assign(snapshot,{state:"inactive"});
    db.close();

    snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
    db = openDatabase(path);
    const restarted = testStores(db);
    restarted.catalog.recordRequest(book.id, reader.id);
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    expect(await tick()).toBe(true);
    expect(restarted.jobs.listJobsByType("acquisition").map(job=>job.id)).toEqual([jobId]);
    expect(client.resumes).toEqual([hash, hash]);
    expect(snapshot.state).toBe("downloading");
    expect(restarted.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    const saved = () => JSON.parse(restarted.operations.get(id)!.state_json!).members[0].saved.progress;
    const start = Date.parse(snapshot.observedAt);
    expect(saved()).toMatchObject({ lastBytes: 0, progressedAt: start, awaitingStart: true });

    // Another inactive read must not buy another window after the SQLite round trip.
    snapshot.state = "inactive";
    snapshot.observedAt = new Date(start + 60_000).toISOString();
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    expect(await tick()).toBe(true);
    expect(saved()).toMatchObject({ lastBytes: 0, progressedAt: start, awaitingStart: true });
    expect(client.adds).toEqual([hash]);
    expect(search).toHaveBeenCalledTimes(1);
    expect(restarted.jobs.listJobsByType("download")).toHaveLength(0);
  } finally {
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
});
