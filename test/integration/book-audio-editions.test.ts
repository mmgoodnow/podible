import { storedEditionScore } from "../fixtures/book-publication";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { forBuildManifestationChapters, forCrossSeedOffer } from "../fixtures/inputs";
import { expect, test, setSystemTime } from "bun:test";
import { DOWNLOAD_STALL_MS } from "../../src/media/download-lifecycle";
import { createPodibleFetchHandler } from "../../src/http";
import { provenFiles } from "@podible/lifecycle/store";
import { streamAudioManifestation } from "../../src/library/media";
import { bookManualSelectionKey } from "../../src/library/quality-intent";
import { readFile, rm } from "node:fs/promises";
import { fixture, query, releases } from "../fixtures/audio-editions";

test("requesting the same performance resumes its lost add without a second search or download", async () => {
  const f = await fixture();
  try {
    const add = f.torrentClient.ensureAdded.bind(f.torrentClient);
    let sends = 0;
    f.torrentClient.ensureAdded = async input => {
      sends++;
      await add(input);
      throw Error("Lost client reply");
    };
    const {jobId} = await f.queue("narrated");
    await expect(f.observing(jobId!)).rejects.toThrow("Lost client reply");
    const inspect=f.torrentClient.inspect.bind(f.torrentClient);
    f.torrentClient.inspect=async()=>{throw Error("Lost client connection");};
    await f.until(()=>f.op(jobId!).status==="failed",/Lost client connection/);
    f.torrentClient.inspect=inspect;
    expect(sends).toBe(1);
    const searches = f.io.searches;
    expect((await f.queue("narrated")).jobId).toBe(jobId);
    await f.observing(jobId!);
    expect(f.io.searches).toBe(searches);
    await f.complete("reading");
    await f.published("narrated",jobId!);
    expect(sends).toBe(1);
  } finally { await f.close(); }
},15000);

test("reader requests both performances, publishes ordered parts, and preserves the current audiobook and manual hold", async () => {
  const f = await fixture();
  try {
    const narrated = await f.queue("narrated");
    await f.observing(narrated.jobId!);
    await f.complete("reading");
    await f.published("narrated",narrated.jobId!);
    const current = (await f.playback()).audio!;
    expect(current.label).toBe("Narrated audiobook");
    const selected = () => f.db.query("SELECT version_id,publisher_id FROM lifecycle_publications WHERE status='active' AND item_id=?").values("audio:"+f.book.id);
    expect(selected()).toEqual([["book:"+current.manifestationId,f.source(narrated.jobId!)]]);
    storedEditionScore(f.repo.assets, current.manifestationId, 7);
    expect(f.repo.assets.getManifestation(current.manifestationId)).toBeTruthy();
    const hold = bookManualSelectionKey(f.book.id, "audio");
    f.repo.settings.setJsonState(hold, { selectedAt: "manual fixture" });

    const [drama, repeat] = await Promise.all([f.queue("dramatized"), f.queue("dramatized")]);
    expect(repeat.jobId).toBe(drama.jobId);
    await f.observing(drama.jobId!);
    await f.complete("drama2");
    await f.until(() => f.inspected(drama.jobId!,"drama2"));
    expect(f.inspected(drama.jobId!,"drama1")).toBe(false);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
    expect((await f.status("dramatized")).status).toBe("importing");
    expect((await f.queue("dramatized")).jobId).toBe(drama.jobId);
    expect((await f.playback()).audioOptions.map((row) => row.manifestationId)).toEqual([current.manifestationId]);
    expect((await f.caller.book.editions(f.params)).audio).toHaveLength(1);
    const future = current.manifestationId+1;
    await expect(f.caller.book.chapters({ ...f.params, manifestationId: future })).rejects.toMatchObject({ code: "NOT_FOUND" });
    expect(f.repo.assets.getManifestationWithContainers(future)).toBeNull();
    const stream = () => new Request(`http://localhost/stream/m/${future}.mp3`, { headers: { range: "bytes=0-31",cookie:"podible_session=edition-reader" } });
    const handle = createPodibleFetchHandler(f.db,Date.now());
    expect((await handle(stream())).status).toBe(404);

    await f.complete("drama1");
    await f.published("dramatized",drama.jobId!);
    expect(f.db.query("SELECT key FROM app_state WHERE key GLOB 'book-audio-edition*'").all()).toEqual([]);
    const staged = f.repo.assets.getManifestation((await f.status("dramatized")).manifestationId!)!;
    expect(staged.label).toBe("Dramatized / GraphicAudio");
    expect(staged.id).toBe(future);
    expect(f.db.query(`SELECT DISTINCT position,native_id FROM (${provenFiles}) WHERE acquisition_id=?
      ORDER BY position`).values(f.source(drama.jobId!))).toEqual([[0,f.hash("drama1")],[1,f.hash("drama2")]]);
    const playback = await f.playback();
    expect(playback.audio).toEqual(current);
    expect(playback.audioOptions.map((row) => row.manifestationId)).toEqual([current.manifestationId, staged.id]);
    expect(f.repo.assets.getManifestation(current.manifestationId)?.preferred_score).toBe(7);
    expect(f.repo.settings.getJsonState<{ selectedAt: string }>(hold)).toEqual({ selectedAt: "manual fixture" });
    expect(f.repo.assets.listAssetsByManifestation(staged.id).map((asset) => asset.sequence_in_manifestation)).toEqual([0, 1]);
    const ready = f.repo.assets.getManifestationWithContainers(staged.id)!;
    const range = await streamAudioManifestation(stream(), forBuildManifestationChapters(f.repo), ready.manifestation, ready.containers);
    expect(range.status).toBe(206);
    expect((await handle(stream())).status).toBe(206);
    for (const [position,id] of ["drama1","drama2"].entries()) {
      expect(await readFile(ready.containers[position]!.files[0]!.path)).toEqual(Buffer.from(f.parts[id]!.bytes));
    }
    expect((await range.arrayBuffer()).byteLength).toBe(32);
    expect(await f.queue("dramatized")).toMatchObject({ status: "ready", manifestationId: staged.id, jobId: drama.jobId });
    expect(f.torrentClient.adds).toHaveLength(3);
    expect(selected()).toEqual([["book:"+current.manifestationId,f.source(narrated.jobId!)]]);
    expect(f.io.searches).toBe(2);
    f.repo.bookReleases.setStatus(ready.containers[0]!.asset.source_release_id!, "failed", "Incorrect part");
    expect((await f.status("dramatized")).status).toBe("failed");
    expect((await f.queue("dramatized")).jobId).not.toBe(drama.jobId);
  } finally { await f.close(); }
}, 15_000);

test.each(["intact","missing"])("requested audio verifies the first file when the second arrives (%s)", async state => {
  const f = await fixture();
  try {
    const request = await f.queue("dramatized");
    await f.observing(request.jobId!);
    await f.complete("drama1");
    await f.until(() => f.inspected(request.jobId!,"drama1"));
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
    expect((await f.playback()).audioOptions).toEqual([]);
    if (state === "missing") await rm(f.file("drama1"));
    await f.complete("drama2");
    if (state === "intact") {
      await f.published("dramatized",request.jobId!);
      expect((await f.playback()).audioOptions).toHaveLength(1);
      expect(f.db.query(`SELECT p.publisher_id,v.acquisition_id=p.publisher_id,count(DISTINCT s.part)
        FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
        JOIN lifecycle_file_sources s ON s.version_id=p.version_id AND s.item_id=p.item_id
        WHERE p.status='active' AND s.acquisition_id=v.acquisition_id GROUP BY p.item_id`).values()).toEqual([
          [f.source(request.jobId!),1,2], [f.source(request.jobId!),1,2],
        ]);
    } else {
      await f.until(async () => {
        expect((await f.playback()).audioOptions).toEqual([]);
        return (await f.status("dramatized")).status === "failed";
      },/ENOENT/);
      expect(f.op(request.jobId!).status).toBe("failed");
      expect((await f.playback()).audioOptions).toEqual([]);
    }
    expect(f.torrentClient.adds).toHaveLength(2);
    expect(f.db.query("SELECT receipt FROM operations WHERE kind='acquisition'").values()).toEqual([[request.jobId!]]);
  } finally { await f.close(); }
}, 15_000);

test("explicit performance keeps only the matched part's reuse evidence and dispatches it on import", async () => {
  const copies = [releases[1]!.title + " Mirror", releases[0]!.title + " Different source"];
  const f = await fixture({copies,mirrors:{copy0:"drama2",copy1:"drama2"}});
  try {
    const request = await f.queue("dramatized");
    await f.observing(request.jobId!);
    const original = f.torrentClient.records.has(f.hash("drama2")) ? "drama2" : "copy0";
    const mirror = original==="drama2" ? "copy0" : "drama2";
    expect(f.torrentClient.adds).toEqual([f.hash("drama1"),f.hash(original)]);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    await f.complete("drama1");
    await f.until(() => f.inspected(request.jobId!,"drama1"));
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    await f.complete(original);
    await f.published("dramatized",request.jobId!);
    const receipts = f.repo.crossSeed.receipts();
    expect(receipts).toHaveLength(1);
    expect(crossSeedOffer(forCrossSeedOffer(f.repo), receipts[0]!.command).title).toBe(f.parts[mirror]!.release.title);
    expect(f.torrentClient.adds).toEqual([f.hash("drama1"),f.hash(original)]);
  } finally { await f.close(); }
}, 15_000);

test("only the fixed authenticated edition request is accepted; uncertain or mismatched selections never snatch", async () => {
  const f = await fixture({onlyCopies:true,copies:[releases[2]!.title,query+" MP3",query+" GraphicAudio MP3"],
    filenames:{copy2:releases[2]!.title}});
  try {
    await expect(f.anonymous.book.requestAudioEdition({ ...f.params, edition: "dramatized" })).rejects.toMatchObject({ code: "UNAUTHORIZED" });
    await expect(f.caller.book.requestAudioEdition({ bookId: 99999, edition: "dramatized" })).rejects.toMatchObject({ code: "NOT_FOUND" });
    const extra = { ...f.params, edition: "dramatized" as const, url: "https://untrusted.invalid", preferredScore: 1000 };
    await expect(f.caller.book.requestAudioEdition(extra)).rejects.toMatchObject({ code: "BAD_REQUEST" });
    const settings = f.repo.settings.ensureSettings();
    f.repo.settings.updateSettings({ ...settings, agents: { ...settings.agents, apiKey: "" } });
    // Targeted discovery and matching local recordings both work without model credentials.
    expect((await f.caller.book.audioEditionRequests(f.params)).enabled).toBe(true);

    const first = await f.queue("dramatized");
    await f.until(()=>f.op(first.jobId!).status==="waiting" && f.state(first.jobId!).wakes.some(w=>w.why==="retry"));
    expect((await f.status("dramatized")).status).toBe("no_match");
    const second = await f.queue("dramatized");
    expect(second.jobId).toBe(first.jobId);
    expect(f.torrentClient.adds).toEqual([]);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toEqual([]);
    const searches=f.io.searches;
    f.discover("complete",query+" GraphicAudio Complete MP3");
    await f.observing(first.jobId!);
    expect(f.io.searches).toBeGreaterThan(searches);
    expect(f.torrentClient.adds).toEqual([f.hash("complete")]);
    await f.complete("complete");
    await f.published("dramatized",first.jobId!);
    expect((await f.status("dramatized")).jobId).toBe(first.jobId);
    expect(f.torrentClient.adds).toEqual([f.hash("complete")]);
  } finally { await f.close(); }
}, 15_000);

test("a provider alias for an existing torrent cannot reparent it or mark a new edition ready", async () => {
  const f = await fixture();
  try {
    const release = f.repo.bookReleases.create({ bookId: f.book.id, mediaType: "audio", title: "Prior release", provider: "previous",
      url: "https://fixture.invalid/old-url", infoHash: f.hash("reading"), status: "imported" });
    const {jobId}=await f.queue("narrated");
    await f.until(async () => (await f.status("narrated")).status === "no_match");
    expect(f.repo.bookReleases.forBook(f.book.id)).toEqual([release]);
    expect(f.torrentClient.adds).toEqual([]);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
    expect(f.state(jobId!).publications).toEqual([]);
    f.discover("alternative",query+" English Read by Jane Reader MP3");
    await f.observing(jobId!);
    expect(f.torrentClient.adds).toEqual([f.hash("alternative")]);
    await f.complete("alternative");
    await f.published("narrated",jobId!);
    expect(f.repo.bookReleases.get(release.id)).toEqual(release);
    expect(f.torrentClient.adds).toEqual([f.hash("alternative")]);
  } finally { await f.close(); }
}, 15_000);

test("targeted import failure does not fall back to another performance or publish audio", async () => {
  const f = await fixture({badImport:"reading"});
  try {
    const request = await f.queue("narrated");
    await f.observing(request.jobId!);
    await f.complete("reading");
    await f.until(async () => (await f.status("narrated")).status === "failed",/Unplayable audio/);
    expect(f.torrentClient.adds).toEqual([f.hash("reading")]);
    expect(f.op(request.jobId!).status).toBe("failed");
    expect(f.torrentClient.records.get(f.hash("reading"))?.snapshot.state).toBe("seeding");
    expect(f.state(request.jobId!).publications).toEqual([]);
    expect(f.repo.bookReleases.forBook(f.book.id).map(row => row.status)).toEqual(["failed"]);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
    expect(f.db.query("SELECT receipt FROM operations WHERE kind='acquisition'").values()).toEqual([[request.jobId!]]);
    expect((await f.playback()).audioOptions).toEqual([]);
  } finally { await f.close(); }
}, 15_000);

test("targeted download failure cannot enqueue generic recovery or leak private provider errors", async () => {
  const copyTitle = releases[2]!.title + " Mirror";
  const f = await fixture({copies:[copyTitle]});
  try {
    const request = await f.queue("narrated");
    await f.observing(request.jobId!);
    const record=[...f.torrentClient.records.values()][0]!;
    record.snapshot.message="private tracker error";
    const before=f.op(request.jobId!).due_ms;
    setSystemTime(Date.now()+DOWNLOAD_STALL_MS);
    record.snapshot.observedAt=new Date().toISOString();
    await f.until(()=>f.op(request.jobId!).due_ms>before);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    // An edition may try another recording of the same performance
    // within the existing acquisition. It cannot widen to the drama.
    expect([...f.torrentClient.adds].sort()).toEqual([f.hash("reading"),f.hash("copy0")].sort());
    expect(f.db.query("SELECT receipt FROM operations WHERE kind='acquisition'").values()).toEqual([[request.jobId!]]);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
    const response = JSON.stringify(await f.caller.book.audioEditionRequests(f.params));
    expect(response).not.toMatch(/private tracker|never-expose|\.torrent/);
    expect((await f.playback()).audioOptions).toEqual([]);
  } finally { await f.close(); }
}, 15_000);

test("two named narrators stay independently requestable and distinguishable in the player", async () => {
  const names = ["Jane Reader", "Paul Smith"];
  const f = await fixture({ onlyCopies: true, copies: names.map(name => query+" English Read by "+name+" MP3") });
  try {
    const request = (narrator: string) => f.caller.book.requestAudioEdition({
      ...f.params, edition:"narrated", narrator, language:"EN",
    });
    const editions: number[] = [];
    for (const [index,name] of names.entries()) {
      const {jobId} = await request(name);
      await f.observing(jobId!);
      await f.complete("copy"+index);
      await f.until(() => f.op(jobId!).status === "done");
      const ready = await request(name);
      expect(ready.status).toBe("ready");
      if (ready.manifestationId === null) throw Error("Ready performance has no stream");
      editions.push(ready.manifestationId);
    }
    expect(new Set(editions).size).toBe(2);
    const playback = await f.playback();
    expect(playback.audio?.manifestationId).toBe(editions[0]);
    for (const [index,name] of names.entries()) {
      expect(playback.audioOptions).toContainEqual(expect.objectContaining({
        manifestationId: editions[index], label: "Narrated audiobook · "+name+" · en",
      }));
      expect((await request(name)).manifestationId).toBe(editions[index]);
    }
    expect(f.torrentClient.adds).toEqual([f.hash("copy0"), f.hash("copy1")]);
  } finally { await f.close(); }
}, 15000);
