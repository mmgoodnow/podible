import { expect, spyOn, test } from "bun:test";
import { renameSync } from "node:fs";
import * as acquisition from "@podible/engine/acquisition";
import type { FileRecord, ItemScope } from "@podible/engine/item";
import { AttemptStore } from "@podible/lifecycle/store";
import { indexerGateway } from "../../src/media/indexer-gateway";
import type { RecoveryResource, RecoveryResult } from "../../src/media/recovery-types";
import { fixture } from "../fixtures/pressure";
import { withLibrary } from "./application-integration-host";
import { dispatchUntil, prepareUpgrade } from "./upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;

function savedItem({db}: Host, id: string) {
  const row = db.query<{workId:string;format:string;policyKey:string;active:string|null}, [string]>(`
    SELECT i.work_id workId,i.format,i.policy_key policyKey,p.version_id active FROM lifecycle_items i
    LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active' WHERE i.id=?`).get(id)!;
  const {workId, ...item} = row;
  const files = db.query<FileRecord, [string|null,string]>(`SELECT f.id,f.path,f.size_bytes sizeBytes FROM lifecycle_version_files v
    JOIN lifecycle_files f ON f.id=v.file_id WHERE v.version_id=? AND v.item_id=? ORDER BY v.sequence`)
    .all(row.active,id);
  return {workId, item:{id, ...item, wanted:true, files}};
}

function incumbent(f: Host, ids: string[], action: ItemScope["action"]) {
  const saved = ids.map(id => savedItem(f,id));
  for (const {item} of saved) {
    expect(item.files.length).toBeGreaterThan(0);
    expect(item.active).not.toBeNull();
  }
  return {workId:saved[0]!.workId, action, items:saved.map(s => s.item)};
}

test("S1 persisted scopes drive acquisition across families", async () => {
  using subjects = spyOn(acquisition, "acquisitionSubject");
  const scopes = () => subjects.mock.calls.map(call => call[3]);
  await withLibrary(async app => {
    const {items, filmRequest} = await app.request();
    const before = items.map(({itemId}) => savedItem(app.f,itemId));
    await app.drain();
    for (const {workId,item} of before) {
      expect(scopes()).toContainEqual({workId, action:"initial", items:expect.arrayContaining([item])});
      expect(savedItem(app.f,item.id).item.active).not.toBeNull();
    }
    subjects.mockClear();
    app.f.repo.jobs.admit({kind:"movie",targetId:filmRequest.targetId,reason:"recovery"});
    const expected = incumbent(app.f,["movie:" + filmRequest.targetId],"recovery");
    await app.worker()();
    expect(scopes()[0]).toEqual(expected);

    // A retry sees newly activated files, not a newly invented upgrade intent.
    const {db,repo} = app.f;
    const job = repo.jobs.listJobsByType("acquire")[0]!;
    const id = "discovery:" + job.id;
    new AttemptStore(db).reopen(id,new Date().toISOString());
    const resumed = repo.jobs.acquisitionScope(job);
    expect(resumed.action).toBe("initial");
    expect(resumed.items[0]!.files.length).toBeGreaterThan(0);
    await app.f.reopen();
    expect(app.f.db.query("SELECT reason FROM lifecycle_acquisitions WHERE id=?").values(id)).toEqual([["initial"]]);
    expect(app.f.repo.jobs.acquisitionScope(job)).toEqual(resumed);
    const [item] = resumed.items;
    app.f.db.run(`UPDATE lifecycle_requests SET withdrawn_at='later' WHERE id IN
      (SELECT id FROM lifecycle_request_items WHERE item_id=?)`, [item!.id]);
    expect(app.f.repo.jobs.acquisitionScope(job)).toEqual({...resumed,items:[{...item!,wanted:false}]});
  });

  for (const family of ["book","movie","TV pack","synthetic album"] as const) {
    await using f = await fixture();
    const {services, items, job} = await prepareUpgrade(f,family,false);
    const expected = incumbent(f,items,"upgrade");
    subjects.mockClear();
    await dispatchUntil(f,services,() => f.repo.jobs.getJobStatus(job) === "succeeded");
    expect(scopes()[0]).toEqual(expected);
  }
}, 30_000);

for (const mediaType of ["audio", "ebook"] as const) {
  test.each(["live", "restarted"])("wrong-file review rejects the acquired " + mediaType + " release and queues recovery (%s)", async mode => {
    await withLibrary(async app => {
      const { book } = await app.request();
      await app.drain();
      const { f } = app;
      const asset = f.repo.assets.listAssetsByBook(book.id).find(row =>
        row.source_release_id && f.repo.bookReleases.get(row.source_release_id)?.media_type === mediaType)!;
      const releaseId = asset.source_release_id!;
      const release = "book:" + releaseId;
      const { acquisition_id: owner } = f.db.query<{ acquisition_id: string }, [string]>(
        "SELECT acquisition_id FROM lifecycle_release_sources WHERE release_id=?").get(release)!;
      expect(owner).toStartWith("discovery:");
      if (mode === "restarted") await f.reopen();
      const report = await app.serve()<{jobId:number; action:string}>("library.reportImportIssue", {
        bookId: book.id, mediaType, releaseId, manifestationId: asset.manifestation_id,
      });
      expect(report.action).toBe("wrong_file_review_queued");
      if (mode === "restarted") await f.reopen();
      expect(await app.worker()()).toBe(true);
      expect(f.repo.jobs.getJobStatus(report.jobId)).toBe("cancelled");
      const rejectedRelease = f.repo.bookReleases.get(releaseId)!;
      expect(rejectedRelease.status).toBe("failed");
      const decisions = new AttemptStore(f.db).decisions(owner, mediaType + ":" + book.id);
      const rejected = decisions.filter(d => d.event === "candidate-rejected").map(d => JSON.parse(d.reference));
      expect(rejected).toEqual([expect.objectContaining({
        jobId: report.jobId, acquisitionId: owner, releaseId: release, reason: "wrong-file",
      })]);
      const replacements = () => f.db.query<{job:number;id:string;reason:string;item_id:string}, [number]>(`
        SELECT j.id AS job,a.id,a.reason,m.item_id FROM jobs j
        JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
        WHERE j.type='acquire' AND j.payload_json ->> '$.repairReviewJobId'=?`).all(report.jobId);
      const queued = replacements();
      expect(queued).toHaveLength(1);
      const {job} = queued[0]!;
      expect(queued[0]).toEqual({job,id:"discovery:"+job,reason:"recovery",item_id:mediaType + ":" + book.id});
      await f.reopen();
      expect(replacements()).toEqual(queued);
      const repair = f.repo.jobs.getJob(job)!;
      expect(repair.status).toBe("queued");
      expect(JSON.parse(repair.payload_json!).rejectedInfoHashes).toContain(rejectedRelease.info_hash);
      expect(f.repo.jobs.assertBookReservation(repair)).toBe(mediaType);
      expect(f.repo.jobs.acquisitionScope(repair).action).toBe("recovery");
    });
  }, 15_000);
}

test("restart preserves initial and upgrade intent for book feed jobs", async () => {
  await using f = await fixture();
  const {services, job} = await prepareUpgrade(f,"book",false);
  const attempts = () => f.db.query("SELECT * FROM lifecycle_acquisitions ORDER BY id").all();
  const original = attempts();
  expect(original).toMatchObject([{reason:"initial"}, {reason:"upgrade"}]);
  await f.reopen();
  expect(attempts()).toEqual(original);
  await f.reopen();
  expect(attempts()).toEqual(original);
  expect(f.repo.jobs.acquisitionScope(f.repo.jobs.getJob(job)!).action).toBe("upgrade");
  await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job) === "succeeded");
}, 15_000);

test("S1 content loss reopens book and ordered workers with recovery intent", async () => {
  await withLibrary(async app => {
    const {items, targets} = await app.request();
    await app.drain();
    const affected = targets.filter(key => key.namespace === "item");
    for (const key of affected) {
      const {path} = savedItem(app.f,key.id).item.files[0]!;
      expect(path.startsWith(app.f.root + "/")).toBe(true);
      renameSync(path,path + ".lost");
    }
    const rpc = app.serve();
    const {resources} = await rpc<{resources:RecoveryResource[]}>("recovery.preview",{targets:affected});
    const {results} = await rpc<{results:RecoveryResult[]}>("recovery.recover",{
      operationId:crypto.randomUUID(), targets:resources.map(({key,revision}) =>
        ({key,expectedRevision:revision,action:"queue-acquisition"})),
    });
    expect(results.map(r => r.status)).toEqual(["queued","queued","queued"]);
    await app.f.reopen();
    // The lost releases must not be re-offered as their own replacements.
    using books = spyOn(indexerGateway,"search").mockResolvedValue({results:[],failures:[]});
    using ordered = spyOn(app.disc.clients.indexer,"search").mockResolvedValue([]);
    using subjects = spyOn(acquisition,"acquisitionSubject");
    await app.drain();
    expect(books).toHaveBeenCalled();
    expect(ordered).toHaveBeenCalled();
    const actual = subjects.mock.calls.flatMap(([, , ,scope]) => scope.items.map(item => {
      expect(scope.action).toBe("recovery");
      return item.id;
    }));
    expect([...new Set(actual)].sort()).toEqual(items.filter(i => i.family === "book" || i.family === "album")
      .map(i => i.itemId).sort());
  });
}, 30_000);

test("S1 stale scopes cannot start acquisition", async () => {
  await withLibrary(async app => {
    const {items} = await app.request();
    await app.f.reopen();
    const {db} = app.f;
    const tick = app.worker();
    using rank = spyOn(app.disc.clients.indexer, "search");
    for (const {itemId,family} of items.slice(0,5)) {
      const [job] = db.query<{id:number}, [string]>(`SELECT j.id FROM jobs j
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=j.acquisition_id
        WHERE m.item_id=? AND m.reserved=1`).all(itemId);
      db.run("UPDATE operations SET due_ms=CASE WHEN input_json ->> '$.jobId'=? THEN 0 ELSE ? END",
        [job!.id, Date.now() + 86_400_000]);
      if (family === "tv") {
        db.run(`UPDATE lifecycle_acquisitions SET decision_json='{"batchEpisodeIds":[99999]}'
          WHERE id=(SELECT acquisition_id FROM jobs WHERE id=?)`, [job!.id]);
      } else db.run("UPDATE lifecycle_items SET policy_key='stale' WHERE id=?", [itemId]);
      await expect(tick()).rejects.toThrow(/Mismatched job acquisition|Catalog item no longer matches demand/);
    }
    expect(rank).not.toHaveBeenCalled();
    expect(app.books.addAttempts).toEqual([]);
    expect(app.movie.stats.searches).toBe(0);
    expect(app.tv.stats.searches).toBe(0);
    expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
    expect(db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  });

  await using f = await fixture();
  const {services, items} = await prepareUpgrade(f,"movie");
  const {active} = savedItem(f,items[0]!).item;
  f.db.run("UPDATE lifecycle_versions SET file_manifest='[]' WHERE id=?", [active]);
  using subjects = spyOn(acquisition, "acquisitionSubject");
  await expect(dispatchUntil(f,services,() => false)).rejects.toThrow("Incomplete active version files");
  expect(subjects).not.toHaveBeenCalled();
  expect(savedItem(f,items[0]!).item.active).toBe(active);
}, 30_000);
