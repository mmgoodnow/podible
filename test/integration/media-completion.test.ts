import { expect, test } from "bun:test";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { runSnatch } from "../../src/library/service";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test("returning demand resumes a withdrawn book after a lost pause reply and eleven minutes of downtime", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "book-resume-")));
  const path = join(root, "app.sqlite");
  const settings = defaultSettings({ libraryRoot: root });
  const client = new MockBookTorrentClient(join(root, ".podible", "downloads"));
  let db = openDatabase(path);
  const tick = () => operationDispatcher({ repo: new BooksRepo(db), getSettings: () => settings,
    bookTorrentClient: client, downloadNetworkAvailable: async () => true })();
  try {
    const repo = new BooksRepo(db);
    const book = repo.catalog.createBook({ title: "Fixture", author: "Author" });
    const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
    repo.catalog.recordRequest(book.id, reader.id);
    const offer = { provider: "fixture", providerGuid: "book", url: "https://fixture.invalid/book" };
    repo.registrationCache.put({ ...offer, key: torrentCacheKeyFor(offer), torrentBytes: bookTorrentMetainfo("book.mp3") });
    const { release, jobId } = await runSnatch(repo, settings, {
      ...offer, bookId: book.id, mediaType: "audio", title: book.title,
    }, { automatic: true, requiresDemand: true, bookTorrentClient: client });
    const hash = release.info_hash;
    const snapshot = client.records.get(hash)!.snapshot;
    const id = repo.getJobExecution(jobId!)!.run_id;
    expect(await tick()).toBe(true);
    expect(await tick()).toBe(true);
    expect(repo.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    const pause = client.quiesce.bind(client);
    client.quiesce = async ref => {
      await pause(ref);
      throw new Error("Lost pause reply");
    };
    expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
    await expect(tick()).rejects.toThrow("Lost pause reply");
    expect(snapshot.state).toBe("inactive");
    db.close();

    snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
    db = openDatabase(path);
    const restarted = new BooksRepo(db);
    restarted.catalog.recordRequest(book.id, reader.id);
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    expect(await tick()).toBe(true);
    expect(restarted.listJobsByType("acquire")).toHaveLength(0);
    expect(client.resumes).toEqual([hash, hash]);
    expect(snapshot.state).toBe("downloading");
    expect(restarted.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    const saved = () => JSON.parse(restarted.operations.get(id)!.state_json!).saved.progress;
    const start = Date.parse(snapshot.observedAt);
    expect(saved()).toMatchObject({ lastBytes: 0, progressedAt: start, awaitingStart: true });

    // Another inactive read must not buy another window after the SQLite round trip.
    snapshot.state = "inactive";
    snapshot.observedAt = new Date(start + 60_000).toISOString();
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    expect(await tick()).toBe(true);
    expect(saved()).toMatchObject({ lastBytes: 0, progressedAt: start, awaitingStart: true });
    expect(client.adds).toEqual([hash]);
    expect(restarted.listJobsByType("download")).toHaveLength(1);
  } finally {
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
});
