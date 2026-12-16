import { expect, spyOn, test } from "bun:test";
import { Usage, type ModelProvider } from "@openai/agents-core";
import bencode from "bencode";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { retainedRegistration } from "../../src/library/book-releases";
import { adoptBookContent } from "../../src/library/book-storage";
import * as service from "../../src/library/service";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import * as registration from "../../src/worker/book-registration";
import { machineHandlers } from "../../src/worker/operation-dispatcher";
import { MockBookTorrentClient } from "../mocks/book-torrents";

test.each(["present", "absent", "disappears"])(
  "book child rejects after the parent observes an interrupted sibling add: %s", interruptedAdd);
test.each(["withdrawal with another writer", "approved part disappears", "prefix replaced during inspection", "retryable first writer",
  "first output committed before acknowledgement failure", "prefix replaced during final handoff",
  "prefix replaced before acknowledgement","sibling replaced during recovery"])(
  "book registration handoff: %s", interruptedAdd);

async function interruptedAdd(outcome: string) {
    const root = await realpath(await mkdtemp(join(tmpdir(), "book-add-settlement-")));
    const file = join(root, "app.sqlite");
    let db = openDatabase(file);
    let repo = new BooksRepo(db);
    function reopen() {
      db.close();
      db = openDatabase(file);
      repo = new BooksRepo(db);
    }
    const search = spyOn(service, "runSearchBatch");
    const offline = spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected network request"));
    const reconcile = registration.reconcileBookRegistration;
    const observation = spyOn(registration, "reconcileBookRegistration");
    try {
      const settings = defaultSettings({ libraryRoot: root });
      settings.agents.apiKey = "fake";
      repo.ensureSettings();
      repo.updateSettings(settings);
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
      const selections = withdrawal ? [{ parts: [1] }] : [{ parts: [0, 1, 2] }, { parts: [3] }];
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
      const run = (job: number) => repo.getJobExecution(job)!.run_id;
      let onLog = (_message:string) => {};
      async function turn(kind: "acquire" | "download", job: number) {
        const claim = repo.operations.claim(kind, { id: run(job), concurrency: 2, leaseMs: 30_000 });
        expect(claim).not.toBeNull();
        await machineHandlers({ repo, getSettings: () => settings, modelProvider, bookTorrentClient: client,
          downloadNetworkAvailable: async () => true, onLog })[kind](claim!);
      }
      const first = offers[0]!.infoHash, second = offers[1]!.infoHash, backup = offers[3]!.infoHash;
      const users = () => repo.registrations.state({ clientId: client.id, infoHash: second }).users;
      const bindings = () => repo.bookTorrents.get(second)!.releaseIds;
      const submissions: string[] = [];
      client.beforeAdd = hash => {
        submissions.push(hash);
        if (hash === second && submissions.filter(item => item === second).length === 1) client.failAddReplyOnce = true;
      };
      const parent = service.triggerAutoAcquire(repo, book.id, ["ebook"]);
      if (withdrawal) db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [parent]);
      await expect(turn("acquire", parent)).rejects.toThrow("Lost add acknowledgment");
      expect(client.adds).toEqual(withdrawal ? [second] : [first, second]);
      expect(bindings()).toEqual([]);
      const original = users();
      expect(original).toHaveLength(1);
      reopen();

      if (withdrawal) {
        expect(repo.getJobStatus(parent)).toBe("failed");
        const other = await service.runSnatch(repo, settings, { ...offers[3]!, bookId: book.id }, { bookTorrentClient: client });
        expect(() => repo.retryJob(parent)).toThrow();
        expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
        reopen();
        repo.catalog.recordRequest(book.id, reader.id);
        service.triggerAutoAcquire(repo, book.id, ["ebook"]);
        await turn("acquire", parent);
        reopen();
        expect(repo.listJobsByType("download").map(job => job.id)).toEqual([other.jobId!]);
        expect(repo.getJobStatus(other.jobId!)).toBe("queued");
        expect(repo.getJobStatus(parent)).toBe("cancelled");
        const settled = repo.bookReleases.byInfoHash(second)!;
        expect(retainedRegistration(settled)).toBe(true);
        expect(bindings()).toEqual([settled.id]);
        expect(users()).toEqual([]);
        expect(submissions).toEqual([second, backup]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }

      const child = repo.listJobsByType("download")[0]!;
      async function retryParent() {
        db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run(parent)]);
        await turn("acquire", parent);
      }
      if (outcome === "prefix replaced during final handoff" || outcome === "prefix replaced before acknowledgement") {
        if (outcome === "prefix replaced before acknowledgement") {
          onLog = message => {
            if (message.includes(" part=2 manifestation=")) {
              expect(db.run("UPDATE lifecycle_choice_parts SET role='replaced' WHERE position=0").changes).toBe(1);
              onLog = () => {};
            }
          };
        } else db.exec(`CREATE TEMP TRIGGER lose_first_writer AFTER UPDATE OF writer_job_id ON lifecycle_choice_parts
          WHEN new.position=2 BEGIN
            UPDATE lifecycle_choice_parts SET role='replaced' WHERE choice_id=new.choice_id AND position=0;
          END`);
        await expect(retryParent()).rejects.toThrow("Ordered choice changed");
        expect(repo.getJobStatus(parent)).toBe("queued");
        expect(client.adds).toEqual([first,second,offers[2]!.infoHash]);
        expect(repo.listJobsByType("download")).toHaveLength(3);
        reopen();
        // Once ownership is restored the worker can acknowledge the same
        // three writers without another search or client submission.
        expect(db.run("UPDATE lifecycle_choice_parts SET role='delegate' WHERE role='replaced'").changes).toBe(1);
        await retryParent();
        expect(repo.getJobStatus(parent)).toBe("succeeded");
        expect(submissions).toEqual([first,second,offers[2]!.infoHash]);
        expect(repo.listJobsByType("download")).toHaveLength(3);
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
                expect(db.run("UPDATE lifecycle_choice_parts SET role='replaced' WHERE position=0").changes).toBe(1);
              return inspect(ref);
            };
          }
          return result;
        });
        if (outcome === "prefix replaced during inspection") {
          await expect(retryParent()).rejects.toThrow("Ordered choice changed");
          expect(submissions).toEqual([first,second]);
          expect(repo.listJobsByType("download")).toHaveLength(1);
          return;
        }
        // The handoff may detect the disappearance inline or defer to the next lease.
        try { await retryParent(); } catch (error) {
          if (repo.operations.get(run(parent))?.status !== "ready") throw error;
        }
        reopen();
        if (repo.getJobStatus(parent) === "queued") await retryParent();
        expect(repo.getJobStatus(parent)).toBe("succeeded");
        expect(submissions).toEqual([first, second, second, offers[2]!.infoHash]);
        expect(client.adds).toEqual(submissions);
        const choice = repo.bookChoice(repo.getJob(child.id)!)!;
        expect(choice.slots.map(slot => repo.getJob(slot.writer!)!.release_id))
          .toEqual(offers.slice(0,3).map(offer => repo.bookReleases.byInfoHash(offer.infoHash)!.id));
        expect(repo.listJobsByType("download")).toHaveLength(3);
        expect(users()).toEqual([]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      const committed = outcome === "first output committed before acknowledgement failure";
      if (outcome === "retryable first writer" || committed) {
        const claim = repo.operations.claim("download", { id: run(child.id), concurrency: 1, leaseMs: 30_000 })!;
        if (committed) {
          // Import closes the transfer reservation before the worker acknowledges A.
          const source = join(root, "first.pdf");
          await writeFile(source, "%PDF-1.4".padEnd(100, " "));
          const path = await adoptBookContent(root, source);
          const { manifestationId, sequenceInManifestation } = repo.acquisitionParts!.requireDestination(child);
          repo.operations.checkpoint(claim, { v: 1, release: child.release_id, hash: first }, "inspect");
          repo.transaction(() => {
            repo.bookReleases.setStatus(child.release_id!, "imported");
            repo.assets.addAsset({ bookId: book.id, manifestationId:manifestationId!, sequenceInManifestation:sequenceInManifestation!,
              sourceReleaseId: child.release_id, producerJobId: child.id, kind: "single",
              mime: "application/pdf", totalSize: 100, durationMs: null,
              files: [{ path, sourcePath: source, size: 100, start: 0, end: 99, durationMs: 0 }] });
          });
        }
        repo.operations.advance(claim, () => ({ to: "retry", reason: "temporary outage", at: Date.now(), limit: 1 }));
        reopen();
        expect(repo.getJobStatus(child.id)).toBe("failed");
        expect(repo.bookReservations(book.id, ["ebook"])!.some(row => row.job === child.id)).toBe(!committed);
        const output = repo.assets.findAssetByProducer(child.id);
        if (committed) expect(output?.source_release_id).toBe(child.release_id);
        await retryParent();
        reopen();
        expect(submissions).not.toContain(backup);
        if (committed) {
          expect(submissions).toEqual([first, second, offers[2]!.infoHash]);
          expect(repo.getJobStatus(parent)).toBe("succeeded");
          expect(repo.assets.findAssetByProducer(child.id)?.id).toBe(output!.id);
        }
        expect(repo.listJobsByType("acquire").map(job => job.id)).toEqual([parent]);
        expect(repo.listReleaseDownloadJobs(child.release_id!).map(job => job.id)).toEqual([child.id]);
        expect(repo.bookChoice(repo.getJob(child.id)!)!.slots[0]!.writer).toBe(child.id);
        expect(bindings()).toHaveLength(1);
        expect(users()).toEqual([]);
        expect(search).toHaveBeenCalledTimes(1);
        return;
      }
      const stale = outcome === "sibling replaced during recovery";
      if (stale) {
        await retryParent();
        expect(repo.getJobStatus(parent)).toBe("succeeded");
      }
      await turn("download", child.id);
      await turn("download", child.id);
      const { snapshot } = client.records.get(first)!;
      snapshot.observedAt = new Date(Date.parse(snapshot.observedAt) + 11 * 60_000).toISOString();
      expect(repo.operations.signalTransfers("torrent:" + first)).toBe(1);
      if (outcome === "absent") client.records.delete(second);
      const inspect = client.inspect.bind(client);
      if (stale) {
        client.inspect = async ref => {
          expect(db.run("UPDATE lifecycle_choice_parts SET role='replaced' WHERE position=1").changes).toBe(1);
          return inspect(ref);
        };
        const error = await turn("download",child.id).catch((cause:unknown) => cause);
        expect(repo.listJobsByType("acquire").map(job => job.id)).toEqual([parent]);
        expect(error).toBeInstanceOf(Error);
        expect(repo.bookReleases.byInfoHash(first)?.status).not.toBe("failed");
        return;
      }
      const observations: boolean[] = [];
      client.inspect = async ref => {
        if (ref.nativeId === second) {
          expect(users()).toEqual(original);
          observations.push(client.records.has(second));
        }
        return inspect(ref);
      };
      const successors = () => repo.listJobsByType("acquire").filter(job => job.id !== parent);
      function assertSettled() {
        expect(users()).toEqual([]);
        const release = repo.bookReleases.byInfoHash(second);
        const ids = bindings();
        if (outcome === "absent") {
          expect(release).toBeNull();
          expect(ids).toEqual([]);
        } else {
          expect(release).not.toBeNull();
          expect(retainedRegistration(release!)).toBe(true);
          expect(ids).toEqual([release!.id]);
          expect(repo.listReleaseDownloadJobs(release!.id)).toEqual([]);
        }
        return ids;
      }
      let observedBindings: number[] = [];
      // Interleave after the observation transaction, not inside inspect:
      // the parent considered the selection eligible when it saw B.
      observation.mockImplementationOnce(async (...args) => {
        const result = await reconcile(...args);
        expect(observations).toEqual([outcome !== "absent"]);
        observedBindings = assertSettled();
        if (outcome === "disappears") expect(client.records.delete(second)).toBe(true);
        await turn("download", child.id);
        expect(repo.bookReleases.byInfoHash(first)?.status).toBe("failed");
        expect(successors()).toHaveLength(1);
        expect(client.adds).toEqual([first, second]);
        return result;
      });
      await retryParent();
      expect(repo.getJobStatus(parent)).toBe("succeeded");
      reopen();
      expect(assertSettled()).toEqual(observedBindings);
      expect(successors()).toHaveLength(1);
      const successor = successors()[0]!;
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run(successor.id)]);
      await turn("acquire", successor.id);
      expect(repo.getJobStatus(successor.id)).toBe("succeeded");
      expect(assertSettled()).toEqual(observedBindings);
      expect(client.adds).toEqual([first, second, backup]);
      expect(submissions).toEqual(client.adds);
      expect(client.resumes).toEqual([first]);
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
