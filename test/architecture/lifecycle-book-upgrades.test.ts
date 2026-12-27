import { expect, spyOn, test } from "bun:test";
import { LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { join } from "node:path";
import { readFile, rename, truncate, writeFile } from "node:fs/promises";
import * as openLibrary from "../../src/library/openlibrary";
import { bookManualSelectionKey } from "../../src/library/quality-intent";
import { fixture } from "../fixtures/pressure";
import { admitBookFormats } from "../../src/library/service";
import { queueBookSelection } from "../../src/media/book-selection";
import { forBookAdmission, forQueueBookSelection } from "../fixtures/inputs";
import { presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { book, scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

const credit = "Low Tide Reed English Unabridged Edition 1 Narrated by Alice";
function offer(stem: string, container: "mp3" | "m4b", file: string): Offering {
  return { title: stem + " " + container.toUpperCase(), media: "audio", file, path: stem + "." + container };
}
const first = offer(credit, "mp3", "original.mp3");
const originalParts = [1, 2].map(i => offer(credit + " Part " + i + " of 2", "mp3", "old" + i + ".mp3"));
const replacement = [1, 2].map(i => offer(credit + " Part " + i + " of 2", "m4b", "part" + i + ".m4b"));

type Host = Awaited<ReturnType<typeof fixture>>;

async function recording(f: Host, name: string, originalOffers: Offering[]) {
  const app = await scenario(f, name);
  const { root, db } = f;
  await app.tones(2);
  for (const [position, row] of originalOffers.entries()) {
    const mp3 = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin", "-f", "lavfi", "-i",
      "sine=frequency=" + (position + 3) * 300 + ":sample_rate=16000", "-t", "30", "-c:a", "libmp3lame",
      "-write_xing", "0", "-id3v2_version", "0", join(root, row.file)]);
    if (mp3.exitCode !== 0) throw Error(mp3.stderr.toString());
  }
  await app.present([...originalOffers].reverse());
  const { book: { id } } = await app.rpc("library.create", { openLibraryKey: book.openLibraryKey });
  const item = "audio:" + id;
  const active = () => db.query<{version:string; owner:string}, [string]>(
    "SELECT version_id AS version,publisher_id AS owner FROM lifecycle_publications WHERE item_id=? AND status='active'").all(item);
  const audio = async () => (await app.rpc("library.get", { bookId: id })).book.playback.audio;
  await app.run();
  expect(active()).toHaveLength(1);
  const original = active()[0]!;
  const current = await audio();
  const sources = () => new LifecycleStore(db).reuseFiles([item]).get(item)!;
  const old = sources();
  expect(old).toHaveLength(originalOffers.length);
  expect(current.streamUrl).toBeString();
  const listen = async () => {
    const playback = await audio();
    return app.stream(playback.streamUrl, name, [3, 42]);
  };
  const unchanged = async () => {
    expect(active()).toEqual([original]);
    expect(sources()).toEqual(old);
    expect((await audio()).streamUrl).toBe(current.streamUrl);
    if (originalOffers.length === 1)
      expect((await app.download(current.streamUrl)).equals(await readFile(join(root, originalOffers[0]!.file)))).toBe(true);
    else expect(await app.stream(current.streamUrl, name, [3, 42], "mp3")).toEqual([3, 4]);
  };
  await unchanged();
  const baseline = { notices: app.notices(), accepted: app.count("accepted"), metadata: app.count("file-list") };
  const poll = async (rows: Offering[], mode = "finish") => {
    const searches = app.count("search");
    await app.present([...originalOffers, ...rows].map(row => ({ ...row, visible: false })));
    await presentFeed(root, "audio", rows);
    await app.rpc("indexerFeeds.sync", {});
    await app.run(mode);
    expect(app.count("rss-page")).toBe(1);
    expect(app.count("search")).toBe(searches);
  };
  const upgrades = () => db.query<{id:string}, [string]>(`
    SELECT a.id FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id
    WHERE a.reason='upgrade' AND i.item_id=?`).all(item);
  return { app, id, item, original, active, listen, baseline, poll, unchanged, upgrades, sources, old };
}

async function exercise(name: string, verify: (control: Awaited<ReturnType<typeof recording>>, f: Host) => Promise<void>,
  { pending = false, original = [first] }: { pending?: boolean; original?: Offering[] } = {}) {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: {openlibrary:book.openLibraryKey}, series:[],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous = process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR = join(f.root, "derived");
  try {
    const control = await recording(f, name, original);
    await verify(control, f);
    expect(offline).not.toHaveBeenCalled();
    expect(control.app.count("model")).toBe(0);
    if (!pending) await control.app.save({ item: control.item, before: control.original, after: control.active() });
  } finally {
    if (previous === undefined) delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR = previous;
  }
}

test("A complete compatible audiobook replaces MP3 with M4B through RSS and retains the old files", () =>
  exercise("rss-book-replacement", async ({app, poll, baseline, active, upgrades, unchanged, listen, old, sources}, f) => {
    // Lose the client's reply for part one. Neither a partial transfer nor
    // the later, fully verified but still private copy can change playback.
    await poll(replacement, "crash");
    expect(upgrades()).toHaveLength(1);
    expect(app.count("accepted")).toBe(baseline.accepted + 1);
    await unchanged();
    await app.run("crash-before-extension");
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
    await unchanged();
    await app.run();
    expect(active()).toMatchObject([{owner: upgrades()[0]!.id}]);
    expect(await listen()).toEqual([1, 2]);
    expect(baseline.notices).toBe(2);
    expect(app.notices()).toBe(baseline.notices);
    await app.run();
    expect(app.notices()).toBe(baseline.notices);
    const files = sources();
    expect(files).toHaveLength(2);
    for (const [index, file] of files.entries()) {
      expect((await readFile(file.path)).equals(await readFile(join(f.root, replacement[index]!.file)))).toBe(true);
    }
    expect((await readFile(old[0]!.path)).equals(await readFile(join(f.root, first.file)))).toBe(true);
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
  }), 45_000);

test("Incompatible or uncertain editions do not displace a working audiobook", () =>
  exercise("rss-book-unsafe", async ({app, poll, baseline, upgrades, unchanged}) => {
    const candidates = [
      ...[credit.replace("Alice", "Bob"), credit.replace("English", "Spanish"),
        credit.replace("Unabridged", "Abridged"), credit.replace("Edition 1", "Edition 2"),
        credit.replace(" Narrated by Alice", ""), "Low Tide Reed"]
        .map(stem => offer(stem, "m4b", "part1.m4b")),
      offer(credit.replace("Reed", "Reed WEB"), "mp3", "original.mp3"),
    ];
    await poll(candidates);
    const seen = app.sql(`SELECT DISTINCT r.value->>'$.listing' FROM lifecycle_engine_events e,
      json_each(coalesce(e.event->>'$.receipt.result.value.results',e.event->>'$.reading.results')) r
      WHERE e.acquisition_id IS NULL`);
    expect(seen).toHaveLength(candidates.length);
    expect(upgrades()).toEqual([]);
    expect(app.count("file-list")).toBe(baseline.metadata);
    expect(app.count("accepted")).toBe(baseline.accepted);
    await unchanged();
  }), 45_000);

// Kill the worker after verification and before committing activation. The
// persisted receipt identifies the exact objects that were just verified.
// Failed transactions must leave the old files and playback intact.
function interrupted(name: string, change: (f: Host, id: number, files: string[]) => Promise<void>, failure: RegExp) {
  return exercise("rss-book-" + name, async ({ app, poll, id, baseline, upgrades, unchanged }, f) => {
    await poll(replacement, "crash-before-extension");
    expect(upgrades()).toHaveLength(1);
    const writer = upgrades()[0]!.id;
    const receipts = f.db.query<{ path: string }, [string]>(`
      SELECT o.value->>'$.path' AS path FROM lifecycle_engine_events e,
        json_each(e.event->>'$.receipt.result.value.result.proof', '$.output.objects') o
      WHERE e.acquisition_id=? AND e.event->>'$.receipt.result.kind'='publication'
        AND e.decision IS NULL ORDER BY o.key`).all(writer);
    expect(receipts).toHaveLength(2);
    const files = receipts.map(row => row.path);
    for (const [index, path] of files.entries()) {
      expect((await readFile(path)).equals(await readFile(join(f.root, replacement[index]!.file)))).toBe(true);
    }
    await unchanged();
    await change(f, id, files);
    await expect(worker(f.root, "finish")).rejects.toThrow(failure);
    await unchanged();
    expect(app.count("accepted")).toBe(baseline.accepted + 2);
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE publisher_id=?").values(writer)).toEqual([]);
    expect(f.db.query(`SELECT turn FROM lifecycle_engine_events e, json_each(e.decision,'$.changes') c
      WHERE e.acquisition_id=? AND c.value->>'$.kind'='activate'`).values(writer)).toEqual([]);
  }, { pending: true });
}

test("A manual selection made while an upgrade is in flight wins", () =>
  interrupted("manual", async (f, id) => {
    const choice = sourceRow(f.root, offer(credit.replace("Alice", "Sandy"), "m4b", "part2.m4b"));
    const selection = queueBookSelection(forQueueBookSelection(f.repo), {bookId: id, mediaType: "audio", parts: [choice]});
    expect(selection).toMatchObject({idempotent: false, parts: 1});
    expect(f.repo.operations.get("acquisition:" + selection.acquisitionId)?.status).toBe("ready");
  }, /Changed publication authority|Request changed before effect/), 45_000);

test("A pending ordered choice blocks an automatic replacement", () =>
  interrupted("ordered-choice", async (f, id) => {
    const parts = replacement.map(row => sourceRow(f.root, {
      ...row, title: row.title.replace("Alice", "Sandy"), path: row.path.replace("Alice", "Sandy"),
    }));
    const selection = queueBookSelection(forQueueBookSelection(f.repo), {bookId: id, mediaType: "audio", parts});
    expect(selection).toMatchObject({idempotent: false, parts: 2});
  }, /Changed publication authority|Request changed before effect/), 45_000);

test("A newly confirmed defect in an earlier part blocks a replacement", () =>
  interrupted("defect", async (f) => {
    const sources = replacement.map(row => {
      const hash = sourceRow(f.root, row).infoHash!;
      return f.db.query<{ id: number }, [string]>("SELECT registration_id AS id FROM lifecycle_transfers WHERE native_id=?")
        .get(hash)!.id;
    });
    f.repo.releaseHealth.recordConfirmedNuke({
      reportId: crypto.randomUUID(), sourceTorrentId: sources[0]!, reason: "Part one contains a different recording",
    }, f.user.id);
    expect(f.repo.releaseHealth.evidence(sources[0]!)).toMatchObject({status:"confirmed-nuked"});
    expect(f.repo.releaseHealth.evidence(sources[1]!)).toBeNull();
  }, /Source is a confirmed defective release/), 45_000);

test("A truncated file cannot activate an audiobook replacement", () =>
  interrupted("truncated", async (_f, _id, files) => {
    await truncate(files[0]!, 1);
  }, /Changed or unsafe publication source|Book object changed/), 45_000);

test("A same-size file swap cannot activate an audiobook replacement", () =>
  interrupted("swapped", async (_f, _id, files) => {
    const path = files[0]!;
    await writeFile(path + ".substitute", Buffer.alloc((await readFile(path)).length, 42));
    await rename(path + ".substitute", path);
  }, /Book destination changed/), 45_000);

test("An existing manual edition hold prevents automatic replacement before download", () =>
  exercise("rss-book-held", async ({ app, poll, id, baseline, upgrades, unchanged }, f) => {
    f.repo.settings.setJsonState(bookManualSelectionKey(id, "audio"), { selectedAt: "manual" });
    await poll(replacement);
    expect(upgrades()).toEqual([]);
    expect(app.count("file-list")).toBe(baseline.metadata);
    expect(app.count("accepted")).toBe(baseline.accepted);
    await unchanged();
  }), 45_000);

test("A changed incumbent survives a competing audiobook upgrade after restart", () =>
  exercise("rss-book-incumbent", async ({ app, id, item, original, active, poll, unchanged, upgrades }, f) => {
    // Publish a second real copy so the race can restore the first selection
    // with its own intact files, producer, and complete journal of decisions.
    const remove = f.db.transaction(() => new VersionStore(f.db).unpublish(item, original.version));
    expect(remove().changes).toBe(1);
    const alternate = offer(credit, "mp3", "alternate.mp3");
    const result = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin", "-i", join(f.root, "part1.m4b"),
      "-c:a", "libmp3lame", join(f.root, alternate.file)]);
    if (result.exitCode !== 0) throw Error(result.stderr.toString());
    await app.present([alternate]);
    const owner = admitBookFormats(forBookAdmission(f.repo), id, ["audio"], {priorFailure:true});
    expect(owner.acquisitionIds).toHaveLength(1);
    await app.run();
    const other = active();
    expect(other).toMatchObject([{ owner: owner.acquisitionId }]);
    expect(other[0]!.version).not.toBe(original.version);
    await poll(replacement, "crash-before-extension");
    expect(upgrades()).toHaveLength(1);
    expect(active()).toEqual(other);
    f.db.transaction(() => new VersionStore(f.db).publish(item, original.version, original.owner))();
    await unchanged();
    const accepted = app.count("accepted");
    await expect(worker(f.root, "finish")).rejects.toThrow(/Request changed before effect|Activation would replace a different version/);
    expect(app.count("accepted")).toBe(accepted);
    await unchanged();
  }, { pending: true }), 45_000);

// A single-page PDF with the same text as the fixture EPUB.
function paperback() {
  const stream = "BT /F1 14 Tf 36 120 Td (Low Tide by Reed) Tj ET\n";
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 240 240] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    "<< /Length " + stream.length + " >>\nstream\n" + stream + "endstream",
  ];
  let pdf = "%PDF-1.4\n";
  const offsets = objects.map((body, index) => {
    const offset = pdf.length;
    pdf += (index + 1) + " 0 obj\n" + body + "\nendobj\n";
    return String(offset).padStart(10, "0") + " 00000 n \n";
  });
  const xref = pdf.length;
  pdf += "xref\n0 6\n0000000000 65535 f \n" + offsets.join("");
  return Buffer.from(pdf + "trailer\n<< /Root 1 0 R /Size 6 >>\nstartxref\n" + xref + "\n%%EOF\n");
}

test("A compatible EPUB replaces a PDF through RSS while the original file survives", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: { openlibrary: book.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const app = await scenario(f, "rss-ebook-replacement");
  const stem = "Low Tide Reed English Edition 1 Translated by Robin";
  const pdf: Offering = { media: "ebook", title: stem + " PDF", path: stem + ".pdf", file: "original.pdf" };
  const epub: Offering = { media: "ebook", title: stem + " EPUB", path: stem + ".epub", file: "book.epub", visible: false };
  const original = paperback();
  const replacement = await readFile(join(f.root, epub.file));
  await writeFile(join(f.root, pdf.file), original);
  await app.present([pdf]);
  const { book: { id } } = await app.rpc("library.create", { openLibraryKey: book.openLibraryKey });
  const item = "ebook:" + id;
  const files = () => new LifecycleStore(f.db).reuseFiles([item]).get(item)!;
  const download = async () => {
    const { playback } = (await app.rpc("library.get", { bookId: id })).book;
    return app.download(playback.ebook.downloadUrl);
  };
  await app.run();
  expect(await download()).toEqual(original);
  const before = files();
  expect(before).toHaveLength(1);
  const notices = app.notices(), searches = app.count("search"), adds = app.count("accepted");
  expect(notices).toBe(2);
  await app.present([{ ...pdf, visible: false }, epub]);
  await presentFeed(f.root, "ebook", [epub]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run("crash-before-extension");
  expect(files()).toEqual(before);
  expect(await download()).toEqual(original);
  await app.run();
  expect(await download()).toEqual(replacement);
  expect(files()).toHaveLength(1);
  expect(files()[0]!.path).not.toBe(before[0]!.path);
  expect(await readFile(before[0]!.path)).toEqual(original);
  expect(f.db.query(`SELECT a.reason FROM lifecycle_publications p
    JOIN lifecycle_acquisitions a ON a.id=p.publisher_id WHERE p.item_id=? AND p.status='active'`).values(item))
    .toEqual([["upgrade"]]);
  expect(app.notices()).toBe(notices);
  expect(app.count("accepted")).toBe(adds + 1);
  expect(app.count("rss-page")).toBe(1);
  expect(app.count("search")).toBe(searches);
  expect(app.count("model")).toBe(0);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ item, notices, formats: ["pdf", "epub"] });
}, 45_000);

function replaceParts(shape: "whole" | "parts") {
  return exercise("rss-recording-to-" + shape, async ({ app, item, original, baseline, active, poll, unchanged, listen, upgrades, sources, old }, f) => {
    const better = shape === "parts" ? replacement : [offer(credit, "m4b", "whole.m4b")];
    if (shape === "whole") {
      const audio = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin",
        "-i", join(f.root, replacement[0]!.file), "-i", join(f.root, replacement[1]!.file),
        "-filter_complex", "[0:a][1:a]concat=n=2:v=0:a=1[out]", "-map", "[out]", "-c:a", "aac", join(f.root, better[0]!.file)]);
      if (audio.exitCode !== 0) throw Error(audio.stderr.toString());
    }
    expect(baseline.notices).toBe(2);
    await poll([...better].reverse(), "crash");
    expect(upgrades()).toHaveLength(1);
    expect(app.count("accepted")).toBe(baseline.accepted + 1);
    await unchanged();
    await app.run("crash-before-extension");
    expect(app.count("accepted")).toBe(baseline.accepted + better.length);
    await unchanged();
    await app.run();
    const owner = upgrades()[0]!.id;
    const current = active();
    expect(current).toMatchObject([{ owner }]);
    expect(current[0]!.version).not.toBe(original.version);
    expect(await listen()).toEqual([1, 2]);
    const selected = sources();
    expect(selected).toHaveLength(better.length);
    for (const [files, entries] of [[old, originalParts], [selected, better]] as const)
      for (const [index, file] of files.entries())
        expect((await readFile(file.path)).equals(await readFile(join(f.root, entries[index]!.file)))).toBe(true);
    expect(f.db.query(`SELECT DISTINCT o.acquisition_id FROM lifecycle_publications p
      JOIN lifecycle_version_origins o USING(version_id) WHERE p.item_id=? AND p.status='active'`).values(item))
      .toEqual([[owner]]);
    await app.run();
    expect(active()).toEqual(current);
    expect(app.notices()).toBe(baseline.notices);
    expect(app.count("accepted")).toBe(baseline.accepted + better.length);
  }, { original: originalParts });
}

test("A complete set of M4B parts replaces a multipart MP3 audiobook without mixing sources", () =>
  replaceParts("parts"), 45_000);

test("One whole M4B replaces a multipart MP3 audiobook", () =>
  replaceParts("whole"), 45_000);

test("Short or gapped M4B replacements leave all existing MP3 parts playable", async () => {
  for (const [label, rows] of [
    ["short", [offer(credit + " Part 1 of 1", "m4b", "part1.m4b")]],
    ["gap", [offer(credit + " Part 1 of 3", "m4b", "part1.m4b"), offer(credit + " Part 3 of 3", "m4b", "part2.m4b")]],
  ] as const) {
    await exercise("rss-recording-" + label, async ({ app, poll, baseline, unchanged, upgrades }) => {
      await poll([...rows]);
      expect(upgrades()).toEqual([]);
      expect(app.count("file-list")).toBe(baseline.metadata);
      expect(app.count("accepted")).toBe(baseline.accepted);
      expect(app.notices()).toBe(baseline.notices);
      await unchanged();
    }, { original: originalParts });
  }
}, 45_000);
