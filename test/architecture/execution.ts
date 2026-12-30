// Entry evidence only. History still requires the separate journey and
// downstream traces before it credits any execution requirement.
import assert from "node:assert/strict";
import { spyOn } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { fixture } from "../fixtures/pressure";
import { albumCatalog, albumOffers, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixtureMovie } from "../fixtures/movie-services";
import { book, part, scenario } from "./lifecycle-library";
import { stoppedCopy } from "./lifecycle-probes";

const probes = [
  ["EX01", "album", 1, 1],
  ["EX02", "book", 2, 2],
  ["EX03", "movie", 1, 1],
  ["EX04", "tv", 1, 3],
] as const;

async function exercise() {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: { openlibrary: book.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const app = await scenario(f, "execution", true);
  await app.tones(2);
  await app.present([
    ...albumOffers.map((offer, index) => ({ ...offer, media: "audio" as const, file: "part" + (index + 1) + ".m4b" })),
    part(2, " of 2"), part(1, " of 2"),
    ...["S01E01-E02", "S01E03"].map(label => {
      const title = "A Work " + label + " 1080p";
      return { media: "tv" as const, title, path: title + ".mkv", file: "video.mkv" };
    }),
  ]);
  await app.rpc("items.request", albumRequest);
  await app.rpc("library.create", { openLibraryKey: book.openLibraryKey });
  await app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
  await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });

  // In a copy of the admitted library, fail the shared reducer at its first
  // call. No operation may register a transfer or publish through another path.
  const halted = await stoppedCopy(f.db, f.root, "stopped");
  assert(halted.every(call => call.kind === "step"));
  const admitted = f.db.query<{ id: string; item: string }, []>(`
    SELECT m.acquisition_id AS id,m.item_id AS item FROM lifecycle_acquisition_items m
      JOIN operations o ON o.id='acquisition:'||m.acquisition_id
      WHERE o.kind='acquisition' AND m.reserved=1`).all();
  await app.run("crash");
  await app.run();
  assert.equal(offline.mock.calls.length, 0);
  const published = f.db.query<{ id: string; item: string; turns: number }, []>(`
    SELECT p.publisher_id AS id,p.item_id AS item,count(e.id) AS turns FROM lifecycle_publications p
      JOIN lifecycle_engine_events e ON e.acquisition_id=p.publisher_id AND e.decision IS NOT NULL
      JOIN operations o ON o.id='acquisition:'||p.publisher_id AND o.status='done'
      WHERE p.status='active' GROUP BY p.publisher_id,p.item_id`).all();
  return probes.map(([id, family, count, items]) => {
    const rows = admitted.filter(({item}) => family === "book" ? /^(audio|ebook):/.test(item)
      : family === "album" ? item === albumCatalog.items[0]!.id : item.startsWith(family + ":"));
    const owners = new Set(rows.map(row => row.id));
    const stopped = [...owners].filter(owner => halted.some(call => call.subject.startsWith(owner + ":")));
    const active = rows.filter(row => published.some(p => p.id === row.id && p.item === row.item && p.turns > 0));
    return { id, entry: owners.size === count && stopped.length === count && rows.length === items && active.length === items,
      detail: family + ": " + stopped.length + "/" + count + " acquisitions stopped at step, " +
        active.length + "/" + items + " items published after restart from admission" };
  });
}

try {
  console.log(JSON.stringify(await exercise()));
} catch (error) {
  console.log(JSON.stringify(probes.map(([id]) => ({ id, entry: false, detail: String(error) }))));
}
