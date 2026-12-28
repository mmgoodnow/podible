import { forBookAdmission } from "../fixtures/inputs";
import { expect, setSystemTime, test } from "bun:test";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import * as service from "../../src/library/service";
import { bookTorrent, bookProviders } from "../fixtures/book-providers";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { journal } from "@podible/lifecycle/engine-journal";
import { restore } from "../../src/worker/lifecycle/session";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { silentMp3 } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test("returning demand resumes an externally paused book after withdrawal and eleven minutes of downtime", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "book-resume-")));
  const path = join(root, "app.sqlite");
  const settings = defaultSettings({ libraryRoot: root });
  const client = new MockBookTorrentClient(join(root, ".podible", "downloads"));
  let db = openDatabase(path);
  const tick = () => operationDispatcher({ db, getSettings: () => settings })();
  try {
    const repo = testStores(db);
    const book = repo.catalog.createBook({ title: "Fixture", author: "Author" });
    const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
    repo.catalog.recordRequest(book.id, reader.id);
    const part = bookTorrent("Fixture Author English Audiobook MP3","Fixture Author English.mp3",silentMp3());
    const io = bookProviders(client,()=>[part]);
    using ports = io.ports();
    const {acquisitionId} = service.admitBookFormats(forBookAdmission(repo),book.id,["audio"]);
    const id = "acquisition:"+acquisitionId;
    expect(await tick()).toBe(true);
    const hash = repo.bookReleases.forBook(book.id)[0]!.info_hash;
    const snapshot = client.records.get(hash)!.snapshot;
    expect(repo.operations.get(id)).toMatchObject({ stage: "run", status: "waiting" });
    expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
    expect(client.controls).toEqual([]);
    Object.assign(snapshot,{state:"inactive"});
    db.close();

    snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
    db = openDatabase(path);
    const restarted = testStores(db);
    setSystemTime(new Date(snapshot.observedAt));
    restarted.catalog.recordRequest(book.id, reader.id);
    const { acquisitionId: resumed } = service.admitBookFormats(forBookAdmission(restarted), book.id, ["audio"]);
    if (!resumed) throw Error("Returning demand was not admitted");
    expect(await tick()).toBe(true);
    expect(restarted.jobs.bookReservations(book.id, ["audio"]).map(row => row.acquisition)).toEqual([resumed]);
    expect(client.adds).toEqual([hash]);
    expect(client.resumes).toEqual([hash, hash]);
    expect(snapshot.state).toBe("downloading");
    expect(restarted.operations.get("acquisition:" + resumed)).toMatchObject({ stage: "run", status: "waiting" });
    const progress = () => restore(resumed, journal(db, resumed).read()).state.transfers[0]!.members[0]!.lastProgress;
    const start = snapshot.observedAt;
    expect(progress()).toBe(start);

    // Another inactive read must not buy another window after the SQLite round trip.
    snapshot.state = "inactive";
    snapshot.observedAt = new Date(Date.parse(start) + 60_000).toISOString();
    setSystemTime(new Date(snapshot.observedAt));
    expect(await tick()).toBe(true);
    expect(progress()).toBe(start);
    expect(client.adds).toEqual([hash]);
    expect(io.searches).toBe(1);
    expect(db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[hash]]);
  } finally {
    setSystemTime();
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
});
