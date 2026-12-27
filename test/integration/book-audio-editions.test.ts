import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { forBuildManifestationChapters, forCrossSeedOffer, forReadSelection } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { streamAudioManifestation } from "../../src/library/media";
import { bookManualSelectionKey } from "../../src/library/quality-intent";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { readSelection } from "../../src/media/selected-copies";
import { rm } from "node:fs/promises";
import { fixture, matching, releases } from "../fixtures/audio-editions";

test("requesting the same performance resumes its lost add without a second search or download", async () => {
  const f = await fixture(prompt => matching(prompt,"narrated",[releases[2]!.title]));
  try {
    const add = f.torrentClient.ensureAdded.bind(f.torrentClient);
    let sends = 0;
    f.torrentClient.ensureAdded = async input => {
      sends++;
      await add(input);
      throw Error("Lost client reply");
    };
    const {jobId} = await f.queue("narrated");
    f.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?",[jobId!]);
    await f.until(()=>f.repo.jobs.getJobStatus(jobId!)==="failed");
    expect(sends).toBe(1);
    const searches = f.prompts.length;
    expect((await f.queue("narrated")).jobId).toBe(jobId);
    await f.observing(jobId!);
    expect(f.prompts).toHaveLength(searches);
    await f.complete("reading");
    await f.published("narrated",jobId!);
    expect(sends).toBe(1);
  } finally { await f.close(); }
},15000);

test("reader requests both performances, publishes ordered parts, and preserves the current audiobook and manual hold", async () => {
  const f = await fixture((prompt) => prompt.includes("**narrated**")
    ? matching(prompt, "narrated", [releases[2]!.title]) : matching(prompt, "dramatized", releases.slice(0, 2).map((r) => r.title)));
  try {
    const narrated = await f.queue("narrated");
    await f.observing(narrated.jobId!);
    await f.complete("reading");
    await f.published("narrated",narrated.jobId!);
    const current = (await f.playback()).audio!;
    expect(current.label).toBe("Narrated audiobook");
    const selected = () => f.db.query("SELECT version_id,publisher_id FROM lifecycle_publications WHERE status='active' AND item_id=?").values("audio:"+f.book.id);
    expect(selected()).toEqual([["book:"+current.manifestationId,"discovery:"+narrated.jobId]]);
    f.repo.assets.setManifestationPreference(current.manifestationId, 7);
    expect(f.repo.assets.pruneEmptyManifestationIfUnreferenced(current.manifestationId)).toBe(false);
    const hold = bookManualSelectionKey(f.book.id, "audio");
    f.repo.settings.setJsonState(hold, { selectedAt: "manual fixture" });

    const [drama, repeat] = await Promise.all([f.queue("dramatized"), f.queue("dramatized")]);
    expect(repeat.jobId).toBe(drama.jobId);
    await f.observing(drama.jobId!);
    const staged = f.repo.assets.listManifestationsByBook(f.book.id).find((row) => row.preferred_score === PENDING_EDITION_SCORE)!;
    expect(staged.label).toBe("Dramatized / GraphicAudio");
    await f.complete("drama2");
    await f.until(() => f.repo.assets.listAssetsByManifestation(staged.id).length === 1);
    expect(f.repo.assets.findAssetByProducer(drama.jobId!,1)).toMatchObject({
      manifestation_id:staged.id,sequence_in_manifestation:1,
    });
    expect((await f.status("dramatized")).status).toBe("importing");
    expect((await f.queue("dramatized")).jobId).toBe(drama.jobId);
    expect((await f.playback()).audioOptions.map((row) => row.manifestationId)).toEqual([current.manifestationId]);
    expect((await f.caller.book.editions(f.params)).audio).toHaveLength(1);
    await expect(f.caller.book.chapters({ ...f.params, manifestationId: staged.id })).rejects.toMatchObject({ code: "NOT_FOUND" });
    expect(f.repo.assets.getManifestationWithContainers(staged.id)).toBeNull();
    const stream = new Request(`http://localhost/stream/m/${staged.id}.mp3`, { headers: { range: "bytes=0-31" } });
    const pending = f.repo.assets.listAssetsByManifestation(staged.id).map(asset => ({asset,files:f.repo.assets.getAssetFiles(asset.id)}));
    expect((await streamAudioManifestation(stream, forBuildManifestationChapters(f.repo), staged, pending)).status).toBe(404);

    await f.complete("drama1");
    await f.published("dramatized",drama.jobId!);
    expect(f.db.query("SELECT key FROM app_state WHERE key GLOB 'book-audio-edition*'").all()).toEqual([]);
    expect(f.repo.jobs.discoveryDecision(drama.jobId!)).toMatchObject({ candidate: { id: staged.id, count: 2, ready: true } });
    expect(f.repo.jobs.discoveryDecision(drama.jobId!)).not.toHaveProperty("candidate.parts");
    expect(f.repo.jobs.acquisitionParts.requestedParts(drama.jobId!, staged.id)).toEqual({
      0:{writer:drama.jobId!,releaseId:f.repo.bookReleases.byInfoHash(infoHashFromTorrentBytes(f.torrents.drama1!))!.id},
      1:{writer:drama.jobId!,releaseId:f.repo.bookReleases.byInfoHash(infoHashFromTorrentBytes(f.torrents.drama2!))!.id},
    });
    const playback = await f.playback();
    expect(playback.audio).toEqual(current);
    expect(playback.audioOptions.map((row) => row.manifestationId)).toEqual([current.manifestationId, staged.id]);
    expect(f.repo.assets.getManifestation(current.manifestationId)?.preferred_score).toBe(7);
    expect(f.repo.settings.getJsonState<{ selectedAt: string }>(hold)).toEqual({ selectedAt: "manual fixture" });
    expect(f.repo.assets.listAssetsByManifestation(staged.id).map((asset) => asset.sequence_in_manifestation)).toEqual([0, 1]);
    const ready = f.repo.assets.getManifestationWithContainers(staged.id)!;
    const range = await streamAudioManifestation(stream, forBuildManifestationChapters(f.repo), ready.manifestation, ready.containers);
    expect(range.status).toBe(206);
    expect((await range.arrayBuffer()).byteLength).toBe(32);
    expect(await f.queue("dramatized")).toMatchObject({ status: "ready", manifestationId: staged.id, jobId: drama.jobId });
    expect(f.torrentClient.adds).toHaveLength(3);
    expect(selected()).toEqual([["book:"+current.manifestationId,"discovery:"+narrated.jobId]]);
    expect(f.prompts).toHaveLength(2);
    expect(f.prompts[0]).not.toContain("GraphicAudio Part");
    expect(f.prompts.join("\n")).not.toContain("global preference must not appear");
    f.repo.bookReleases.setStatus(ready.containers[0]!.asset.source_release_id!, "failed", "Incorrect part");
    expect((await f.status("dramatized")).status).toBe("failed");
    expect((await f.queue("dramatized")).jobId).not.toBe(drama.jobId);
  } finally { await f.close(); }
}, 15_000);

test.each(["intact","missing"])("requested audio verifies the first file when the second arrives (%s)", async state => {
  const f = await fixture(prompt => matching(prompt, "dramatized", releases.slice(0, 2).map(r => r.title)));
  try {
    const request = await f.queue("dramatized");
    await f.observing(request.jobId!);
    await f.complete("drama1");
    await f.until(() => f.repo.assets.listAssetsByBook(f.book.id).length === 1);
    const first = f.repo.assets.listAssetsByBook(f.book.id)[0]!;
    expect((await f.playback()).audioOptions).toEqual([]);
    if (state === "missing") await rm(f.repo.assets.getAssetFiles(first.id)[0]!.path);
    await f.complete("drama2");
    await f.until(() => f.repo.assets.listAssetsByBook(f.book.id).length === 2);
    if (state === "intact") {
      await f.published("dramatized",request.jobId!);
      expect((await f.playback()).audioOptions).toHaveLength(1);
      expect(f.db.query(`SELECT p.publisher_id,v.acquisition_id=p.publisher_id,count(DISTINCT s.part)
        FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
        JOIN lifecycle_file_sources s ON s.version_id=p.version_id AND s.item_id=p.item_id
        WHERE p.status='active' AND s.acquisition_id=v.acquisition_id GROUP BY p.item_id`).values()).toEqual([
          ["discovery:"+request.jobId,1,2], ["discovery:"+request.jobId,1,2],
        ]);
    } else {
      const run = f.repo.jobs.getJobExecution(request.jobId!)!.run_id;
      await f.until(async () => {
        expect((await f.playback()).audioOptions).toEqual([]);
        f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failures>0",[run]);
        return (await f.status("dramatized")).status === "failed";
      });
      expect(f.repo.jobs.getJobStatus(request.jobId!)).toBe("failed");
      expect((await f.playback()).audioOptions).toEqual([]);
    }
    expect(f.torrentClient.adds).toHaveLength(2);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
  } finally { await f.close(); }
}, 15_000);

test("explicit performance keeps only the matched part's reuse evidence and dispatches it on import", async () => {
  const copies = [releases[1]!.title + " Mirror", releases[0]!.title + " Wrong part"];
  const f = await fixture(prompt => matching(prompt, "dramatized", releases.slice(0, 2).map(r => r.title), [[], copies]), { copies });
  try {
    const request = await f.queue("dramatized");
    await f.observing(request.jobId!);
    const scope = { media: "audio" as const, targetId: f.book.id };
    const rows = f.repo.bookReleases.forBook(f.book.id);
    expect(rows).toHaveLength(2);
    const part = (i: number) => rows.find(row => row.title === releases[i]!.title)!;
    expect(f.repo.selections.keys("audio",part(0).id)).toEqual([]);
    const keys = f.repo.selections.keys("audio",part(1).id);
    expect(keys).toHaveLength(1);
    const group = readSelection(forReadSelection(f.repo), scope, part(1).id, keys[0]!);
    expect(group.selected.title).toBe(releases[1]!.title);
    expect(group.copies.map(copy => copy.offer.title)).toEqual([copies[0]!]);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    await f.complete("drama1");
    await f.until(() => f.repo.assets.listAssetsByBook(f.book.id).length === 1);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    await f.complete("drama2");
    await f.published("dramatized",request.jobId!);
    const receipts = f.repo.crossSeed.receipts();
    expect(receipts).toHaveLength(1);
    expect(receipts[0]!.command).toMatchObject({ scope, selectionCopyId: group.copies[0]!.id });
    expect(crossSeedOffer(forCrossSeedOffer(f.repo), receipts[0]!.command).title).toBe(copies[0]!);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.downloads.listDownloads().map(row=>[row.job_id,row.part,row.release_id])).toEqual([
      [request.jobId!,0,part(0).id],[request.jobId!,1,part(1).id],
    ]);
    expect(f.prompts[0]).not.toContain("Do not return matching copies");
  } finally { await f.close(); }
}, 15_000);

test("only the fixed authenticated edition request is accepted; uncertain or mismatched selections never snatch", async () => {
  let attempt = 0;
  const f = await fixture((prompt) => ({ ...matching(prompt, attempt === 0 ? "narrated" : "dramatized", [releases[0]!.title]), confidence: attempt === 1 ? 0.4 : 1 }));
  try {
    await expect(f.anonymous.book.requestAudioEdition({ ...f.params, edition: "dramatized" })).rejects.toMatchObject({ code: "UNAUTHORIZED" });
    await expect(f.caller.book.requestAudioEdition({ bookId: 99999, edition: "dramatized" })).rejects.toMatchObject({ code: "NOT_FOUND" });
    const extra = { ...f.params, edition: "dramatized" as const, url: "https://untrusted.invalid", preferredScore: 1000 };
    await expect(f.caller.book.requestAudioEdition(extra)).rejects.toMatchObject({ code: "BAD_REQUEST" });
    const settings = f.repo.settings.ensureSettings();
    f.repo.settings.updateSettings({ ...settings, agents: { ...settings.agents, apiKey: "" } });
    expect((await f.caller.book.audioEditionRequests(f.params)).enabled).toBe(false);
    await expect(f.queue("dramatized")).rejects.toMatchObject({ code: "BAD_REQUEST" });
    f.repo.settings.updateSettings(settings);

    const first = await f.queue("dramatized");
    await f.until(async () => (await f.status("dramatized")).status === "no_match");
    attempt = 1;
    const second = await f.queue("dramatized");
    expect(second.jobId).not.toBe(first.jobId);
    await f.until(async () => (await f.status("dramatized")).status === "no_match");
    attempt = 2;
    await f.queue("dramatized");
    await f.until(async () => (await f.status("dramatized")).status === "no_match");
    expect(f.torrentClient.adds).toEqual([]);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toEqual([]);
  } finally { await f.close(); }
}, 15_000);

test("a provider alias for an existing torrent cannot reparent it or mark a new edition ready", async () => {
  const f = await fixture((prompt) => matching(prompt, "narrated", [releases[2]!.title]));
  try {
    const release = f.repo.bookReleases.create({ bookId: f.book.id, mediaType: "audio", title: "Prior release", provider: "previous",
      url: "https://fixture.invalid/old-url", infoHash: infoHashFromTorrentBytes(f.torrents.reading!), status: "imported" });
    await f.queue("narrated");
    await f.until(async () => (await f.status("narrated")).status === "failed");
    expect(f.repo.bookReleases.forBook(f.book.id).map((row) => row.id)).toEqual([release.id]);
    expect(f.torrentClient.adds).toEqual([]);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
  } finally { await f.close(); }
}, 15_000);

test("targeted import failure does not fall back to another performance or publish audio", async () => {
  const f = await fixture((prompt) => matching(prompt, "narrated", [releases[2]!.title]), { badImport: "reading" });
  try {
    const request = await f.queue("narrated");
    await f.observing(request.jobId!);
    await f.complete("reading");
    await f.until(async () => (await f.status("narrated")).status === "failed");
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.activityReads.decisions([request.jobId!]).get(request.jobId!)?.[0]).toMatchObject({outcome:"stop",reason:"invalid-files"});
    expect(f.repo.bookReleases.forBook(f.book.id).map(row => row.status)).toEqual(["failed"]);
    expect(f.repo.jobs.listJobsByType("import")).toEqual([]);
    expect(f.repo.jobs.listJobsByType("acquire").map((job) => job.id)).toEqual([request.jobId!]);
    expect((await f.playback()).audioOptions).toEqual([]);
  } finally { await f.close(); }
}, 15_000);

test("targeted download failure cannot enqueue generic recovery or leak private provider errors", async () => {
  const copyTitle = releases[2]!.title + " Mirror";
  const f = await fixture((prompt) => matching(prompt, "narrated", [releases[2]!.title], [[copyTitle]]), { stalled: "reading", copies: [copyTitle] });
  try {
    const request = await f.queue("narrated");
    await f.observing(request.jobId!);
    await f.complete("reading");
    await f.until(() => {
      const op = f.repo.operations.get(f.repo.jobs.getJobExecution(request.jobId!)!.run_id);
      return op?.status === "waiting" && !!JSON.parse(op.state_json!).members?.[0]?.saved?.reconsiderAt;
    });
    expect(f.repo.selections.keys("audio",f.repo.bookReleases.forBook(f.book.id)[0]!.id)).toHaveLength(1);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    expect(f.torrentClient.adds).toHaveLength(1);
    expect(f.repo.jobs.listJobsByType("acquire").map((job) => job.id)).toEqual([request.jobId!]);
    expect(f.repo.jobs.listJobsByType("import")).toEqual([]);
    const response = JSON.stringify(await f.caller.book.audioEditionRequests(f.params));
    expect(response).not.toMatch(/private tracker|never-expose|\.torrent/);
    expect((await f.playback()).audioOptions).toEqual([]);
  } finally { await f.close(); }
}, 15_000);
