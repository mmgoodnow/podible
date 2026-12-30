import { pendingVideo } from "../fixtures/video-state";
import { expect, test } from "bun:test";
import { readFile, realpath } from "node:fs/promises";
import { join, relative } from "node:path";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { withdrawTvRequest } from "../../src/tv/service";
import { forScreenWithdrawal } from "../fixtures/inputs";
import { fixture, configureDelivery, drainDeliveries, pendingDeliveries } from "../fixtures/notifications";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

for (const selected of [false, true]) test(`another episode can publish after an interrupted publication; selected=${selected}`, async () => {
  const entry = fixtureTvEntry();
  entry.episodes[2]!.airDate = "2020-01-02";
  const f = await fixture(entry);
  const { repo, db, tv } = f;
  try {
    const firstViewer = f.user("viewer"), secondViewer = f.user("second");
    configureDelivery(repo, [firstViewer, secondViewer]);
    const request = (viewer: typeof firstViewer, key: string) => {
      const request = repo.tv.request(viewer.id, entry, policy, [key]);
      repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: request.episodeIds });
      return request;
    };
    tv.addRelease("first", ["tvdb:7001"]);
    const first = request(firstViewer, "tvdb:7001");
    let serverPath = "";
    tv.services.library.verify = async (_, files) => {
      serverPath = files[0]!.serverPath;
      return selected;
    };
    if (selected) {
      db.exec(`CREATE TEMP TRIGGER interrupt_completion BEFORE UPDATE OF status ON operations
        WHEN NEW.kind='acquisition' AND NEW.status='done' BEGIN SELECT RAISE(ABORT,'interrupted completion'); END`);
      await expect(f.run()).rejects.toThrow("interrupted completion");
      db.exec("DROP TRIGGER interrupt_completion");
    } else {
      await f.run(() => !!serverPath);
      expect(pendingDeliveries(db)).toEqual([]);
      withdrawTvRequest(forScreenWithdrawal(repo), first.requestId);
    }
    const link = join(f.root, "views/plex/tv", relative("/plex/tv", serverPath));
    const object = await realpath(link);
    const bytes = await readFile(object);
    const selectedBefore = repo.tv.activeEpisodes(first.targetId);
    expect(selectedBefore.map(row => row.episode_id)).toEqual(selected ? first.episodeIds : []);
    expect(pendingVideo(repo.tv)).toEqual([]);
    repo.jobs.schedule({ type: "tv_reconcile" });
    tv.clearOffers();
    tv.addRelease("second", ["tvdb:7002"]);
    tv.services.library.verify = async () => true;
    const next = request(secondViewer, "tvdb:7002");
    expect(next.targetId).toBe(first.targetId);
    await f.run();
    const published = repo.tv.activeEpisodes(first.targetId);
    expect(published.map(row => row.episode_id)).toEqual([...selectedBefore.map(row => row.episode_id), ...next.episodeIds]);
    expect(pendingVideo(repo.tv)).toEqual([]);
    expect(await readFile(object)).toEqual(bytes);
    if (selected) {
      expect(published[0]).toEqual(selectedBefore[0]!);
      expect(await realpath(link)).toBe(object);
    }
    expect(tv.stats.snatches).toBe(2);
    const { emails } = await drainDeliveries(repo, selected ? 4 : 2);
    expect(emails.filter(m => m.text.includes("S01E01"))).toHaveLength(selected ? 1 : 0);
    expect(emails.filter(m => m.text.includes("S01E02"))).toHaveLength(1);
  } finally { await f.close(); }
});

test("a catalog rename cannot inherit Plex verification for the previous path", async () => {
  const entry=fixtureTvEntry();
  const f=await fixture(entry);
  try {
    const {repo,tv}=f;
    const viewer=f.user("viewer");
    configureDelivery(repo,[viewer]);
    const request=repo.tv.request(viewer.id,entry,policy,["tvdb:7001"]);
    repo.jobs.admit({kind:"tv",requestId:request.requestId,reason:"initial",episodes:request.episodeIds});
    tv.addRelease("first",["tvdb:7001"]);
    const verified:string[]=[];
    tv.services.library.verify=async (_,files)=>{
      verified.push(files[0]!.serverPath);
      repo.tv.upsertEntry({...entry,title:"Renamed"});
      return true;
    };
    await expect(f.run()).rejects.toThrow("Changed publication authority");
    expect(verified).toEqual([expect.stringContaining("A Work")]);
    expect(repo.tv.activeEpisodes(request.targetId)).toEqual([]);
    expect(pendingDeliveries(f.db)).toEqual([]);
    expect(tv.stats.snatches).toBe(1);
  } finally { await f.close(); }
});
