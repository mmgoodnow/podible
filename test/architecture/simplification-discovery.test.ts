import { expect, test } from "bun:test";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, albumClients, itemIds, offer, tracks, workId } from "../fixtures/album";
import { withPendingFeed } from "./application-integration-host";
import { fixture } from "./application-worker-probe";

async function worker({host, repo, root}: ReturnType<typeof fixture>) {
  const {services, registrations} = albumClients(root);
  const user = repo.identity.upsertUser({provider: "local", providerUserId: "reader", username: "reader"});
  async function drain() {
    const tick = operationDispatcher({...host, itemServices: services});
    for (let i = 0; i < 40; i++) {
      repo.operations.signalTransfers();
      if (!await tick()) return;
    }
    throw Error("Worker did not drain");
  }
  services.discover = async () => [];
  const request = repo.itemJobs.request(user.id, album.family, {workId, items: tracks});
  await drain();
  expect(request.acquisitionId).toBeString();
  expect(repo.operations.get("acquisition:"+request.acquisitionId)).toMatchObject({kind:"acquisition", status:"waiting"});
  services.discover = async () => { throw Error("Unexpected title search"); };
  async function sync() {
    const job = repo.jobs.schedule({type: "indexer_feed_sync"});
    await drain();
    expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  }
  return {services, registrations, sync};
}

test("S3 registered families share feed discovery", async () => {
  // The host closes SQLite after committing all five pages but before any match runs.
  await withPendingFeed(async (app, items, matches) => {
    const {f, disc} = app;
    const {repo, db} = f;
    const captures = () => db.query(`
      SELECT media_type, COUNT(i.id) FROM indexer_feeds f
      JOIN release_inbox i ON i.feed_id=f.id WHERE last_success_at IS NOT NULL
      GROUP BY f.id ORDER BY media_type`).values();
    const expected = ["audio", "ebook", "items:" + album.family, "movie", "tv"].map(media => [media, 1]);
    expect(captures()).toEqual(expected);
    await app.drain();
    for (const {id} of matches) expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
    const delivered = db.query<{id:number},[string]>(`SELECT DISTINCT d.release_id AS id
      FROM lifecycle_engine_deliveries d JOIN lifecycle_acquisition_items m USING(acquisition_id)
      JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_works w ON w.id=i.work_id WHERE w.family=?`).all(album.family);
    expect(delivered).toHaveLength(1);
    expect(repo.releaseInbox.itemOffer(delivered[0]!.id, album.family)).toEqual({workId, offer: offer("original")});
    const active = db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values();
    expect(active.flat()).toEqual(items.map(item => item.itemId).sort());

    const replay = repo.jobs.schedule({type: "indexer_feed_sync"});
    await app.drain();
    expect(repo.jobs.getJobStatus(replay.id)).toBe("succeeded");
    expect(captures()).toEqual(expected);
    expect(db.query("SELECT id FROM operations WHERE receipt > ?").values(replay.id)).toEqual([]);
    expect(disc.registrations).toEqual(["original"]);
  });
}, 30_000);

test("S3 missed pages and duplicate offers are safe", async () => {
  using f = fixture();
  const {repo, db} = f;
  const {services, registrations, sync} = await worker(f);
  const offsets: number[] = [];
  let round = 0;
  services.recent = async () => ({
    async page(offset, limit) {
      offsets.push(offset);
      expect(limit).toBe(100);
      if (offset && round === 1) throw new IndexerError(indexerFailure("tracker", 503, null));
      const row = round ? {title: "Live Set", offer: offer("original")} : {title: "Other", offer: offer("old")};
      return {results: [row], count: 1, total: round ? 2 : 1};
    },
  });
  await sync();
  const feed = () => db.query("SELECT head_key, gap_diagnostics_json FROM indexer_feeds").values()[0]!;
  const prior = feed();
  round++;
  await sync();
  expect(feed()).toEqual(prior);
  expect(db.query("SELECT COUNT(*) FROM release_inbox").values()).toEqual([[1]]);
  expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(0);
  round++;
  await sync();
  expect(JSON.parse(String(feed()[1]))).toMatchObject({
    reason: "history-exhausted", pagesFetched: 2, distinctResults: 1, previousPollFailed: true,
  });
  await sync();
  expect(offsets).toEqual([0, 0, 1, 0, 1, 0]);
  expect(db.query("SELECT COUNT(*) FROM release_inbox").values()).toEqual([[2]]);
  expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
  expect(db.query("SELECT COUNT(*) FROM release_considerations").values()).toEqual([[itemIds.length]]);
  expect(registrations).toEqual(["original"]);
});
