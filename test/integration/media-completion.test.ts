import { forBookAdmission } from "../fixtures/inputs";
import { expect, setSystemTime, test } from "bun:test";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { registrationSweep } from "../../src/db/lifecycle/registration-sweep";
import * as service from "../../src/library/service";
import { bookTorrent, bookProviders } from "../fixtures/book-providers";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { journal } from "@podible/lifecycle/engine-journal";
import { restore } from "../../src/worker/lifecycle/session";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { silentMp3 } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test("returning demand resumes an externally paused book after withdrawal and eleven minutes of downtime",
  () => returnAfterWithdrawal("resume"));

test.each(["unverified", "replaced", "conflicting"] as const)(
  "returning demand refuses a registration when ownership is %s", returnAfterWithdrawal);

async function returnAfterWithdrawal(scenario:"resume"|"unverified"|"replaced"|"conflicting") {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "book-resume-")));
  const path = join(root, "app.sqlite");
  const settings = defaultSettings({ libraryRoot: root });
  const client = new MockBookTorrentClient(join(root, ".podible", "downloads"));
  const inspect = client.inspect.bind(client);
  client.inspect = async ref => {
    const row = await inspect(ref);
    if (scenario!=="unverified") row.registrationDigest ??= "registration-1";
    return row;
  };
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
    if (!acquisitionId) throw Error("Missing acquisition");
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
    if (scenario==="unverified") {
      expect(resumed).not.toBe(acquisitionId);
      expect(restarted.operations.get(id)?.status).toBe("cancelled");
      await tick();
    } else {
      expect(resumed).toBe(acquisitionId);
      if (scenario==="replaced") {
        snapshot.registrationDigest="registration-2";
        await expect(tick()).rejects.toThrow("Transfer identity or destination mismatch");
      } else if (scenario==="conflicting") {
        db.run("UPDATE lifecycle_transfers SET consumer_manifest='[]' WHERE native_id=?", [hash]);
        await expect(tick()).rejects.toThrow("Returning transfer ownership changed");
      } else expect(await tick()).toBe(true);
    }
    if (scenario!=="resume") {
      expect(snapshot.state).toBe("inactive");
      expect(client.resumes).toEqual([hash]);
      expect(client.adds).toEqual([hash]);
      return;
    }
    expect(restarted.jobs.bookReservations(book.id, ["audio"]).map(row => row.acquisition)).toEqual([resumed]);
    expect(client.adds).toEqual([hash]);
    expect(client.resumes).toEqual([hash, hash]);
    expect(snapshot.state).toBe("downloading");
    expect(restarted.operations.get("acquisition:" + resumed)).toMatchObject({ stage: "run", status: "waiting" });
    const transfer = () => restore(resumed, journal(db, resumed).read()).state.transfers[0]!;
    expect(transfer().returning).toBeUndefined();
    expect(JSON.parse(restarted.operations.get(id)!.state_json!).returning).toBeUndefined();
    expect(registrationSweep(db,transfer().id).released).toBe(false);
    const progress = () => transfer().progress?.progressedAt;
    const start = snapshot.observedAt;
    expect(progress()).toBe(Date.parse(start));

    // Another inactive read must not buy another window after the SQLite round trip.
    snapshot.state = "inactive";
    snapshot.observedAt = new Date(Date.parse(start) + 60_000).toISOString();
    setSystemTime(new Date(snapshot.observedAt));
    expect(await tick()).toBe(true);
    expect(progress()).toBe(Date.parse(start));
    expect(client.adds).toEqual([hash]);
    expect(io.searches).toBe(1);
    expect(db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[hash]]);
  } finally {
    setSystemTime();
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
}
