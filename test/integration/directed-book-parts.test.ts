import {
  forFinalizeAudioEdition, forFinalizeBookUpgrade, forQueueAudioEditionRequest,
  forReadAudioEditionStatus,
} from "../fixtures/inputs";
import { reviewBookCandidate } from "../../src/library/quality-agent";
import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import * as service from "../../src/library/service";
import { finalizeAudioEdition, queueAudioEditionRequest, readAudioEditionStatus } from "../../src/library/audio-editions";
import { finalizeBookUpgrade } from "../../src/library/quality-state";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { threeVolumes } from "../fixtures/three-volumes";
import { model } from "../fixtures/model";

function recording(frequency: number) {
  const result = Bun.spawnSync(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i",
    "sine=frequency=" + frequency + ":duration=0.3", "-c:a", "libmp3lame", "-f", "mp3", "pipe:1"]);
  expect(result.exitCode).toBe(0);
  return result.stdout;
}

function directed(media: "audio" | "ebook", count: number) {
  const audio = media === "audio" ? [220, 440, 660].map(recording) : undefined;
  const f = threeVolumes(audio);
  f.settings.agents.apiKey = "fixture";
  f.repo.settings.updateSettings(f.settings);
  const bookId = f.book.id;
  const parts = f.parts.slice(0, count);
  const review = model([
    { primaryQuery: "Three volumes An Author", alternateQuery: null },
    { selections: [{ parts: parts.map((_, i) => i), ...(audio ? { audioEdition: "narrated" } : {}) }],
      confidence: 1, reason: "Complete edition in order" },
    ...parts.map(() => ({ selectedIndices: [0], confidence: 1, reason: "Single file" })),
  ]);
  const search = spyOn(service, "runSearchBatch").mockResolvedValue({
    results: parts.map(({ torrentBytes, ...part }, i) => ({ ...part, guid: part.providerGuid,
      title: "Three volumes An Author English " + part.title + (audio ? " MP3" : " PDF"),
      mediaType: media, sizeBytes: audio?.[i]!.length ?? 100, seeders: 10 - i, leechers: 0, raw: {} })),
    failures: [],
  });
  const tick = () => operationDispatcher({ db: f.repo.db, getSettings: () => f.settings,
    bookTorrentClient: f.client, modelProvider: review.provider, downloadNetworkAvailable: async () => true, onLog() {} })();
  return {
    f, bookId, tick, search,
    async start() {
      if (audio) queueAudioEditionRequest(forQueueAudioEditionRequest(f.repo), bookId, "narrated");
      else {
        const release = f.repo.bookReleases.create({ bookId, mediaType: media, title: "Wrong book",
          provider: "fixture", url: "https://fixture.invalid/wrong", infoHash: "a".repeat(40), status: "imported" });
        const report = f.repo.jobs.createJob({ type: "import", bookId, releaseId: release.id,
          payload: { userReportedIssue: true, rejectedSourcePaths: [] } });
        expect(await tick()).toBe(true);
        expect(JSON.parse(f.repo.jobs.listJobsByType("acquire")[0]!.payload_json!).repairReviewJobId).toBe(report.id);
      }
      const [job] = f.repo.jobs.listJobsByType("acquire");
      f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [job!.id]);
      expect(await tick()).toBe(true);
      expect(f.client.adds).toEqual(f.hashes.slice(0, count));
      return job!.id;
    },
    visible: () => f.repo.assets.editions(bookId)[media]?.manifestation.id,
    interruptPromotion() {
      // SQLite drops the fault on reopen, without disturbing the committed outputs.
      f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion BEFORE UPDATE OF preferred_score ON manifestation_keys
        WHEN NEW.preferred_score >= 0 BEGIN SELECT raise(ABORT,'Interrupted promotion'); END`);
    },
    [Symbol.dispose]() { search.mockRestore(); f[Symbol.dispose](); },
  };
}

test.each(["before verification", "at commit"])("a requested edition rejects a path change %s", async phase => {
  using d = directed("audio", 1);
  const { f, bookId } = d;
  const request = await d.start();
  d.interruptPromotion();
  f.complete(0);
  expect(f.signal(0)).toBe(1);
  await expect(d.tick()).rejects.toThrow("Interrupted promotion");
  f.reopen();
  const candidateId = f.repo.assets.findAssetByProducer(request)!.manifestation_id!;
  let changed = false;
  await expect(finalizeAudioEdition(forFinalizeAudioEdition(f.repo), request, candidateId, () => {
    if (changed || f.db.inTransaction !== (phase === "at commit")) return;
    changed = true;
    expect(f.db.run("UPDATE lifecycle_files SET path=?", [join(f.root, "missing.mp3")]).changes).toBe(1);
  })).rejects.toThrow(phase === "at commit" ? "Publication changed" : "could not be verified");
  expect(changed).toBe(true);
  expect(readAudioEditionStatus(forReadAudioEditionStatus(f.repo), bookId, "narrated").status).not.toBe("ready");
  expect(d.visible()).toBeUndefined();
});

for (const media of ["audio", "ebook"] as const) {
  test.each(["intact", "missing writer"])("one-part directed " + media + " keeps its exact writer across restart: %s", async scenario => {
    using d = directed(media, 1);
    const { f } = d;
    const owner = await d.start();
    d.interruptPromotion();
    f.complete(0);
    expect(f.signal(0)).toBe(1);
    await expect(d.tick()).rejects.toThrow("Interrupted promotion");
    const asset = f.repo.assets.findAssetByProducer(owner)!;
    const candidate = asset.manifestation_id!;
    if (scenario === "missing writer")
      expect(f.db.run("DELETE FROM lifecycle_contributions WHERE job_id=?", [owner]).changes).toBe(1);
    f.reopen();
    if (scenario === "intact") {
      expect(f.repo.jobs.retryJob(owner).status).toBe("queued");
      expect(await d.tick()).toBe(true);
      expect(d.visible()).toBe(candidate);
      expect(f.repo.assets.findAssetByProducer(owner)?.id).toBe(asset.id);
    } else {
      if (media === "audio")
        await expect(finalizeAudioEdition(forFinalizeAudioEdition(f.repo), owner, candidate)).rejects.toThrow("ordered parts");
      else expect(await finalizeBookUpgrade(forFinalizeBookUpgrade(f.repo), (book,facts)=>reviewBookCandidate(f.settings,undefined,book,facts), candidate, ()=>{})).toBe("retained");
      expect(d.visible()).toBeUndefined();
    }
    expect(f.repo.assets.listAssetsByManifestation(candidate)).toHaveLength(1);
    expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });

  test.each(["second import", "promotion", "cancel"])("directed " + media + " preserves committed parts across restart: %s", async scenario => {
    using d = directed(media, 2);
    const { f, bookId } = d;
    const owner = await d.start();
    f.complete(0);
    expect(f.signal(0)).toBe(1);
    expect(await d.tick()).toBe(true);
    const first = f.repo.assets.findAssetByProducer(owner, 0)!;
    const candidate = first.manifestation_id!;
    expect(d.visible()).toBeUndefined();
    f.complete(1);
    if (scenario === "cancel") {
      f.repo.jobs.markJobCancelled(owner);
      f.reopen();
      expect(f.repo.jobs.getJobStatus(owner)).toBe("cancelled");
      expect(f.signal(1)).toBe(0);
      if (media === "audio") await finalizeAudioEdition(forFinalizeAudioEdition(f.repo), owner, candidate);
      else await finalizeBookUpgrade(forFinalizeBookUpgrade(f.repo), (book,facts)=>reviewBookCandidate(f.settings,undefined,book,facts), candidate, ()=>{});
      expect(f.repo.assets.findAssetByProducer(owner, 1)).toBeNull();
      expect(d.visible()).toBeUndefined();
      return;
    }
    expect(f.signal(1)).toBe(1);
    if (scenario === "promotion") d.interruptPromotion();
    else {
      const files = f.client.files.bind(f.client);
      f.client.files = async ref => {
        if (ref.nativeId !== f.hashes[1]) return files(ref);
        f.client.files = files;
        throw Error("Interrupted second import");
      };
    }
    await expect(d.tick()).rejects.toThrow("Interrupted " + scenario);
    f.reopen();
    expect(f.repo.jobs.getJobStatus(owner)).toBe("failed");
    expect(d.visible()).toBeUndefined();
    const second = f.repo.assets.findAssetByProducer(owner, 1);
    expect(Boolean(second)).toBe(scenario === "promotion");
    expect(f.repo.jobs.retryJob(owner).status).toBe("queued");
    expect(await d.tick()).toBe(true);
    expect(f.repo.jobs.getJobStatus(owner)).toBe("succeeded");
    expect(d.visible()).toBe(candidate);
    if (media === "audio") expect(readAudioEditionStatus(forReadAudioEditionStatus(f.repo), bookId, "narrated").status).toBe("ready");
    const outputs = f.repo.assets.listAssetsByManifestation(candidate);
    expect(outputs.map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
    expect(outputs[0]!.id).toBe(first.id);
    if (second) expect(outputs[1]!.id).toBe(second.id);
    for (const [i, output] of outputs.entries()) {
      expect(f.repo.assets.findAssetByProducer(owner, i)?.id).toBe(output.id);
      expect(output.source_release_id).toBe(f.repo.bookReleases.byInfoHash(f.hashes[i]!)!.id);
    }
    expect(d.search).toHaveBeenCalledTimes(1);
    expect(f.client.adds).toEqual(f.hashes.slice(0, 2));
  });
}
