import { expect, spyOn } from "bun:test";
import { LifecycleStore } from "@podible/lifecycle/store";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import * as openLibrary from "../../src/library/openlibrary";
import { fixture } from "../fixtures/pressure";
import { presentFeed, type Offering } from "./lifecycle-client";
import { book, scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

export const credit = "Low Tide Reed English Unabridged Edition 1 Narrated by Alice";
export function offer(stem: string, container: "mp3" | "m4b", file: string): Offering {
  return { title: stem + " " + container.toUpperCase(), media: "audio", file, path: stem + "." + container };
}
export const first = offer(credit, "mp3", "original.mp3");
export const originalParts = [1, 2].map(i => offer(credit + " Part " + i + " of 2", "mp3", "old" + i + ".mp3"));
export const replacement = [1, 2].map(i => offer(credit + " Part " + i + " of 2", "m4b", "part" + i + ".m4b"));

type Host = Awaited<ReturnType<typeof fixture>>;

async function recording(f: Host, name: string, originalOffers: Offering[]) {
  const app = await scenario(f, name);
  const { root, db } = f;
  // The two M4B source files encode tones 1 and 2. An MP3 baseline has
  // independent tones 3 and 4 so a mixed replacement is audible.
  await app.tones(2);
  const m4b = originalOffers[0]!.file.endsWith(".m4b");
  for (const [position, row] of originalOffers.entries()) {
    if (m4b) continue;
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
    else expect(await app.stream(current.streamUrl, name, [3, 42], m4b ? "m4b" : "mp3"))
      .toEqual(m4b ? [1, 2] : [3, 4]);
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

export async function exercise(name: string, verify: (control: Awaited<ReturnType<typeof recording>>, f: Host) => Promise<void>,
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

// Kill the worker after verification and before committing activation. The
// persisted receipt identifies the exact objects that were just verified.
// Failed transactions must leave the old files and playback intact.
export function interrupted(name: string, change: (f: Host, id: number, files: string[], writer: string) => Promise<void>,
  failure: RegExp, candidates = replacement) {
  return exercise("rss-book-" + name, async ({ app, poll, id, baseline, upgrades, unchanged }, f) => {
    await poll(candidates, "crash-before-extension");
    expect(upgrades()).toHaveLength(1);
    const writer = upgrades()[0]!.id;
    const receipts = f.db.query<{ path: string }, [string]>(`
      SELECT o.value->>'$.path' AS path FROM lifecycle_engine_events e,
        json_each(e.event->>'$.receipt.result.value.result.proof', '$.output.objects') o
      WHERE e.acquisition_id=? AND e.event->>'$.receipt.result.kind'='publication'
        AND e.decision IS NULL ORDER BY o.key`).all(writer);
    expect(receipts).toHaveLength(candidates.length);
    const files = receipts.map(row => row.path);
    for (const [index, path] of files.entries()) {
      expect((await readFile(path)).equals(await readFile(join(f.root, candidates[index]!.file)))).toBe(true);
    }
    await unchanged();
    await change(f, id, files, writer);
    await expect(worker(f.root, "finish")).rejects.toThrow(failure);
    await unchanged();
    expect(app.count("accepted")).toBe(baseline.accepted + candidates.length);
    expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE publisher_id=?").values(writer)).toEqual([]);
    expect(f.db.query(`SELECT turn FROM lifecycle_engine_events e, json_each(e.decision,'$.changes') c
      WHERE e.acquisition_id=? AND c.value->>'$.kind'='activate'`).values(writer)).toEqual([]);
  }, { pending: true });
}
