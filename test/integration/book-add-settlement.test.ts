import { forBookAdmission, forQueueBookSelection } from "../fixtures/inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import { expect, spyOn, test } from "bun:test";
import { Usage, type ModelProvider } from "@openai/agents-core";
import bencode from "bencode";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { adoptBookContent } from "../../src/library/book-storage";
import * as service from "../../src/library/service";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import * as registration from "../../src/worker/book-registration";
import { tickJob } from "../fixtures/native-worker";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test.each(["present", "absent", "disappears"])(
  "book selection rejected after observing an interrupted sibling add: %s", interruptedAdd);
test.each(["withdrawal with another writer", "approved part disappears", "prefix replaced during inspection", "retryable first writer",
  "manual join after restart", "one manual part only",
  "first output committed before acknowledgement failure", "prefix replaced during final handoff",
  "prefix replaced before acknowledgement","sibling replaced during recovery","blocked after restart"])(
  "book registration handoff: %s", interruptedAdd);

async function interruptedAdd(outcome: string) {
    const root = await realpath(await mkdtemp(join(tmpdir(), "book-add-settlement-")));
    const file = join(root, "app.sqlite");
    let db = openDatabase(file);
    let repo = testStores(db);
    function reopen() {
      db.close();
      db = openDatabase(file);
      repo = testStores(db);
    }
    const search = spyOn(service, "runSearchBatch");
    const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected network request"));
    const reconcile = registration.reconcileBookRegistration;
    const observation = spyOn(registration, "reconcileBookRegistration");
    try {
      const settings = defaultSettings({ libraryRoot: root });
      settings.agents.apiKey = "fake";
      repo.settings.ensureSettings();
      repo.settings.updateSettings(settings);
      const book = repo.catalog.createBook({ title: "A complete book", author: "Author" });
      const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
      repo.catalog.recordRequest(book.id, reader.id);
      const offers = ["first", "second", "third", "backup"].map((guid, index) => {
        const torrentBytes = bencode.encode({ info: { name: guid + ".pdf", length: 100,
          "piece length": 16384, pieces: Buffer.alloc(20) } });
        const infoHash = inspectMetainfo(torrentBytes).infoHash;
        const source = { provider: "Fixture", providerGuid: guid, url: "https://fixture.invalid/" + guid, infoHash };
        repo.registrationCache.put({ ...source, key: torrentCacheKeyFor(source), torrentBytes });
        return { ...source, guid, title: "A complete book Author English " + guid + " PDF",
          mediaType: "ebook" as const, seeders: 10 - index, leechers: 0, sizeBytes: 100, raw: {} };
      });
      search.mockResolvedValue({ results: offers, failures: [] });
      const withdrawal = outcome === "withdrawal with another writer";
      const single = withdrawal || outcome === "manual join after restart";
      const selections = single ? [{ parts: [1] }] : [{ parts: [0, 1, 2] }, { parts: [3] }];
      const replies = [{ primaryQuery: "A complete book Author", alternateQuery: null },
        { selections, confidence: 1, reason: "Complete editions" }];
      const modelProvider: ModelProvider = { getModel: () => ({
        async getResponse() {
          const reply = replies.shift();
          if (!reply) throw new Error("Unexpected review");
          return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed",
            content: [{ type: "output_text", text: JSON.stringify(reply) }] }] };
        }, async *getStreamedResponse() { throw new Error("Unexpected streaming"); },
      }) };
      const client = new MockBookTorrentClient(join(root, ".podible", "downloads"), "transmission:" + randomUUID());
      const run = (job: number) => repo.jobs.getJobExecution(job)!.run_id;
      let onLog = (_message:string) => {};
      async function turn(job: number) {
        expect(await tickJob({db: repo.db,getSettings:()=>settings,modelProvider,bookTorrentClient:client,
          downloadNetworkAvailable:async()=>true,onLog},job)).toBe(true);
      }
      const first = offers[0]!.infoHash, second = offers[1]!.infoHash, backup = offers[3]!.infoHash;
      const users = () => repo.registrations.state({ clientId: client.id, infoHash: second }).users;
      const bindings = () => repo.bookTorrents.get(second)!.releaseIds;
      const submissions: string[] = [];
      client.beforeAdd = hash => {
        submissions.push(hash);
        if (hash === second && submissions.filter(item => item === second).length === 1) client.failAddReplyOnce = true;
      };
      const parent = service.admitBookFormats(forBookAdmission(repo), book.id, ["ebook"]).jobId;
      if (withdrawal) db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [parent]);
      await expect(turn(parent)).rejects.toThrow("Lost add acknowledgment");
      expect(client.adds).toEqual(single ? [second] : [first, second]);
      expect(bindings()).toEqual([]);
      const original = users();
      expect(original).toHaveLength(1);
      reopen();

      if (withdrawal) {
        expect(repo.jobs.getJobStatus(parent)).toBe("failed");
        const other = queueBookSelection(forQueueBookSelection(repo), { bookId: book.id, mediaType: "ebook", parts: [offers[3]!] });
        await turn(other.jobId);
        expect(repo.operations.get(run(other.jobId))).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(() => repo.jobs.retry(parent)).toThrow(/already owns/);
        expect(repo.jobs.getJobStatus(parent)).toBe("failed");
        expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
        reopen();
        repo.catalog.recordRequest(book.id, reader.id);
        expect(service.admitBookFormats(forBookAdmission(repo), book.id, ["ebook"]).jobId).toBe(other.jobId);
        await turn(parent);
        reopen();
        expect(repo.jobs.listJobsByType("acquire").map(job => job.id).sort()).toEqual([parent, other.jobId].sort());
        expect(repo.operations.get(run(other.jobId))).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(repo.jobs.getJobStatus(parent)).toBe("cancelled");
        const settled = repo.bookReleases.byInfoHash(second)!;
        expect(settled).toMatchObject({status:"cancelled",error:null});
        expect(bindings()).toEqual([settled.id]);
        expect(users()).toEqual([]);
        expect(submissions).toEqual([second, backup]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }

      const writer = () => repo.jobs.getJob(parent)!;
      const release = (hash:string) => repo.bookReleases.byInfoHash(hash)!;
      const source = (hash:string) => repo.jobs.acquisitionParts.source(writer(),release(hash).id)!;
      const choice = () => repo.jobs.acquisitionParts.get("book:"+source(first).manifestationId)!;
      function assertBound(count:number) {
        expect(repo.jobs.listJobsByType("download")).toEqual([]);
        expect(repo.jobs.listJobsByType("acquire").map(job => job.id)).toEqual([parent]);
        const slots = choice().slots;
        for (const [i,offer] of offers.slice(0,count).entries()) {
          const id = release(offer.infoHash).id;
          expect(slots[i]).toMatchObject({writer:parent,release:"book:"+id});
          expect(source(offer.infoHash)).toMatchObject({releaseId:id,part:i,sequenceInManifestation:i});
          expect(repo.jobs.listReleaseDownloadJobs(id).map(job=>job.id)).toEqual([parent]);
        }
        expect(repo.jobs.bookReservations(book.id,["ebook"]).map(row=>row.job)).toEqual([parent]);
      }
      async function retryParent() {
        db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run(parent)]);
        await turn(parent);
      }
      if (single || outcome === "one manual part only") {
        await retryParent();
        reopen();
        expect(repo.operations.get(run(parent))).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId).toBe(parent);
        await turn(parent);
        const id = release(second).id;
        expect(() => repo.jobs.authorizeDownload(parent,id+100)).toThrow("Invalid download authorization");
        repo.jobs.authorizeDownload(parent,id);
        reopen();
        expect(repo.catalog.withdrawRequest(book.id,reader.id)).toBe(true);
        reopen();
        await turn(parent);
        expect(repo.jobs.getJobStatus(parent)).toBe(single ? "queued" : "cancelled");
        expect(repo.jobs.bookReservations(book.id,["ebook"]).map(row=>row.job)).toEqual(single ? [parent] : []);
        if (!single) expect(release(first).status).toBe("cancelled");
        expect(submissions).toEqual(single ? [second] : [first,second,offers[2]!.infoHash]);
        expect(users()).toEqual([]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      assertBound(1);
      if (outcome === "prefix replaced during final handoff" || outcome === "prefix replaced before acknowledgement") {
        if (outcome === "prefix replaced before acknowledgement") {
          onLog = message => {
            if (message.includes(" part=2 manifestation=")) {
              expect(db.run("UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=0").changes).toBe(1);
              onLog = () => {};
            }
          };
        } else db.exec(`CREATE TEMP TRIGGER lose_first_writer AFTER UPDATE OF writer_job_id ON lifecycle_choice_parts
          WHEN new.position=2 BEGIN
            UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE choice_id=new.choice_id AND position=0;
          END`);
        await expect(retryParent()).rejects.toThrow("Incomplete ordered choice ownership");
        expect(repo.jobs.getJobStatus(parent)).toBe("queued");
        expect(client.adds).toEqual([first,second,offers[2]!.infoHash]);
        expect(db.query("SELECT count(*) AS n FROM lifecycle_contributions WHERE job_id=?").get(parent)).toEqual({n:3});
        reopen();
        // Once ownership is restored the worker can acknowledge the same
        // three contributions without another search or client submission.
        expect(db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=0 AND writer_job_id IS NULL",[parent]).changes).toBe(1);
        await retryParent();
        expect(repo.operations.get(run(parent))).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(submissions).toEqual([first,second,offers[2]!.infoHash]);
        assertBound(3);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      if (outcome === "approved part disappears" || outcome === "prefix replaced during inspection") {
        observation.mockImplementationOnce(async (...args) => {
          const result = await reconcile(...args);
          expect(bindings()).toHaveLength(1);
          expect(client.records.delete(second)).toBe(true);
          if (outcome === "prefix replaced during inspection") {
            const inspect = client.inspect.bind(client);
            client.inspect = async ref => {
              if (ref.nativeId === second)
                expect(db.run("UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=0").changes).toBe(1);
              return inspect(ref);
            };
          }
          return result;
        });
        if (outcome === "prefix replaced during inspection") {
          await expect(retryParent()).rejects.toThrow("Incomplete ordered choice ownership");
          expect(submissions).toEqual([first,second]);
          expect(db.query("SELECT count(*) AS n FROM lifecycle_contributions WHERE job_id=?").get(parent)).toEqual({n:1});
          return;
        }
        // The handoff may detect the disappearance inline or defer to the next lease.
        try { await retryParent(); } catch (error) {
          if (repo.operations.get(run(parent))?.status !== "ready") throw error;
        }
        reopen();
        if (repo.operations.get(run(parent))?.status === "ready") await retryParent();
        expect(repo.operations.get(run(parent))).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(submissions).toEqual([first, second, second, offers[2]!.infoHash]);
        expect(client.adds).toEqual(submissions);
        assertBound(3);
        expect(users()).toEqual([]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      const committed = outcome === "first output committed before acknowledgement failure";
      if (outcome === "retryable first writer" || committed) {
        await retryParent();
        assertBound(3);
        const op = repo.operations.get(run(parent))!;
        expect(op).toMatchObject({status:"waiting",stage:"observe-transfer"});
        expect(repo.operations.signalTransfers("torrent:" + first)).toBe(1);
        const claim = repo.operations.claim("acquire", { id: run(parent), concurrency: 1, leaseMs: 30_000 })!;
        const firstId = release(first).id;
        const grant = source(first);
        if (committed) {
          const input = join(root, "first.pdf");
          await writeFile(input, "%PDF-1.4".padEnd(100, " "));
          const path = await adoptBookContent(root, input);
          repo.operations.checkpoint(claim, JSON.parse(claim.state_json!).attachment, "inspect");
          repo.jobs.transaction(() => {
            repo.bookReleases.setStatus(firstId, "imported");
            repo.assets.addAsset({bookId:book.id, manifestationId:grant.manifestationId!,
              sequenceInManifestation:grant.sequenceInManifestation!, sourceReleaseId:firstId,
              producerJobId:parent, producerPart:grant.part, kind:"single", mime:"application/pdf",
              totalSize:100, durationMs:null,
              files:[{path,sourcePath:input,size:100,start:0,end:99,durationMs:0}]});
          });
        }
        repo.operations.advance(claim, () => ({ to:"retry", reason:"temporary outage", at:Date.now(), limit:1 }));
        reopen();
        expect(repo.jobs.getJobStatus(parent)).toBe("failed");
        assertBound(3);
        const output = repo.assets.findAssetByProducer(parent,grant.part);
        if (committed) expect(output?.source_release_id).toBe(firstId);
        expect(service.admitBookFormats(forBookAdmission(repo),book.id,["ebook"]).jobId).toBe(parent);
        reopen();
        expect(repo.operations.get(run(parent))).toMatchObject({status:"ready",stage:committed?"inspect":"observe-transfer"});
        if (!committed) await turn(parent);
        else expect(repo.assets.findAssetByProducer(parent,grant.part)?.id).toBe(output!.id);
        assertBound(3);
        expect(submissions).toEqual([first,second,offers[2]!.infoHash]);
        expect(bindings()).toHaveLength(1);
        expect(users()).toEqual([]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      const inspect = client.inspect.bind(client);
      if (outcome === "blocked after restart") {
        await retryParent();
        assertBound(3);
        reopen();
        const admin = repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
        const torrent = new TorrentRecordsRepo(db).get(client.id,first)!;
        repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
        await retryParent();
        expect(release(first).status).toBe("failed");
        expect(release(second).status).not.toBe("failed");
        expect(submissions).toEqual([first,second,offers[2]!.infoHash,backup]);
        return;
      }
      if (outcome === "sibling replaced during recovery") {
        await retryParent();
        assertBound(3);
        const { snapshot } = client.records.get(first)!;
        snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
        expect(repo.operations.signalTransfers("torrent:" + first)).toBe(1);
        client.inspect = async ref => {
          if (ref.nativeId === first)
            expect(db.run("UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=1").changes).toBe(1);
          return inspect(ref);
        };
        await expect(turn(parent)).rejects.toThrow("Missing acquisition output");
        expect(repo.jobs.listJobsByType("acquire").map(job => job.id)).toEqual([parent]);
        expect(release(first).status).not.toBe("failed");
        expect(submissions).not.toContain(backup);
        return;
      }
      if (outcome === "absent") expect(client.records.delete(second)).toBe(true);
      const observations: boolean[] = [];
      client.inspect = async ref => {
        if (ref.nativeId === second) {
          expect(users()).toEqual(original);
          observations.push(client.records.has(second));
        }
        return inspect(ref);
      };
      function assertSettled() {
        expect(users()).toEqual([]);
        const release = repo.bookReleases.byInfoHash(second);
        const ids = bindings();
        if (outcome === "absent") {
          expect(release).toBeNull();
          expect(ids).toEqual([]);
        } else {
          expect(release).not.toBeNull();
          expect(release!).toMatchObject({status:"cancelled",error:null});
          expect(ids).toEqual([release!.id]);
          expect(repo.jobs.listReleaseDownloadJobs(release!.id)).toEqual([]);
        }
        return ids;
      }
      let observedBindings: number[] = [];
      // Reject the prefix after the uncertain add was observed, before the
      // same writer can consume its settlement or submit the next part.
      observation.mockImplementationOnce(async (...args) => {
        const result = await reconcile(...args);
        expect(observations).toEqual([outcome !== "absent"]);
        observedBindings = assertSettled();
        if (outcome === "disappears") expect(client.records.delete(second)).toBe(true);
        const admin = repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
        const torrent = new TorrentRecordsRepo(db).get(client.id,first)!;
        repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:torrent.id,reason:"Defective"},admin.id);
        expect(client.adds).toEqual([first, second]);
        return result;
      });
      await retryParent();
      expect(observations).toEqual([outcome !== "absent"]);
      reopen();
      expect(assertSettled()).toEqual(observedBindings);
      expect(repo.jobs.listJobsByType("acquire").map(job=>job.id)).toEqual([parent]);
      expect(repo.jobs.listJobsByType("download")).toEqual([]);
      expect(repo.operations.get(run(parent))).toMatchObject({status:"waiting",stage:"observe-transfer"});
      expect(source(backup).releaseId).toBe(release(backup).id);
      expect(() => repo.jobs.authorizeDownload(parent,release(first).id)).toThrow("Invalid download authorization");
      expect(repo.jobs.activeBookDownloads(book.id).map(row=>row.info_hash)).toEqual([backup]);
      expect(client.adds).toEqual([first, second, backup]);
      expect(submissions).toEqual(client.adds);
      expect(client.resumes).toEqual([backup]);
      expect(search).toHaveBeenCalledTimes(1);
      expect(offline).not.toHaveBeenCalled();
    } finally {
      observation.mockRestore();
      offline.mockRestore();
      search.mockRestore();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
}
