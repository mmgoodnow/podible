import { expect, test } from "bun:test";
import { bookViewer, movieActions, movieViewer, seasonChoices } from "../../src/application/viewer";
import { bookClaims, bookRequests, videoCards } from "../../web/src/screen-status";
import { film, hdAndPending4k, videoFixture, type VideoFixture } from "./application-video";

async function cards(f: VideoFixture, user: string, query = "") {
  const published = await f.rpc("catalog.available", { query }, user);
  const movies = await f.rpc("requests.list", {}, user);
  const tv = await f.rpc("tv.requestCards", {}, user);
  return videoCards(published, movies.requests, tv.requests);
}

async function books(f: VideoFixture, user: string) {
  const result = await f.rpc("requests.list", { family: "book" }, user);
  if (!("catalog" in result)) throw Error("Missing book request catalog");
  return bookRequests(result.catalog);
}

async function seasons(f: VideoFixture, user: string) {
  const detail = await f.rpc("tv.details", { tmdbId: 70 }, user);
  return seasonChoices(detail.series!.seasons, detail.seasons);
}

test("S4 viewer state agrees across library surfaces", async () => {
  await using f = await videoFixture();
  const { hd, uhd } = await hdAndPending4k(f);
  // Leave just the pending policy on the viewer. Playback must come from
  // the publication, never from another active request for the HD version.
  await f.rpc("requests.withdraw", { requestId: hd.id });
  const detail = await f.rpc("movies.get", film);
  const viewer = movieViewer(detail.availableInLibrary, detail.requests);
  expect(viewer).toMatchObject({
    playable: true, wantedByMe: true, outstanding: true, canRequest: false, canWithdraw: true,
    tracked: [{ id: uhd.id, available: false }],
  });
  expect(movieActions(viewer.primary!)).toMatchObject({ canUpgrade: false, canWithdraw: true });
  const home = await cards(f, "one");
  expect(home).toHaveLength(1);
  expect(home[0]!.viewer).toEqual(viewer);
  expect(home[0]!.badge.label).toContain("Available");
  expect(await cards(f, "one", hd.movie.title)).toEqual(home);
  expect((await f.rpc("catalog.recent")).movies[0]?.tmdbId).toBe(hd.movie.tmdbId);

  const { id: bookId } = f.repo.catalog.createBook({ title: "Atlas", author: "A", addedByUserId: f.one });
  const { id: manifestationId } = f.repo.assets.addManifestation({ bookId, kind: "audio", preferredScore: 1 });
  f.repo.assets.addAsset({ bookId, manifestationId, sequenceInManifestation: 0, kind: "single", mime: "audio/mpeg",
    totalSize: 10, durationMs: 50, files: [{ path: "atlas.mp3", start: 0, end: 10, size: 10, durationMs: 50 }] });
  const book = await f.rpc("library.get", { bookId });
  if (!("book" in book)) throw Error("Missing book");
  const state = bookViewer(book.book.playback, book.requestedByMe);
  expect(state).toMatchObject({ playable: true, outstanding: true, canWithdraw: true,
    formats: [{ kind: "audio", playable: true }, { kind: "ebook", playable: false }] });
  expect(await books(f, "one")).toMatchObject([{ id: bookId, viewer: state }]);
  expect(await books(f, "two")).toEqual([]);
  await f.rpc("library.withdraw", { bookId });
  expect(await books(f, "one")).toEqual([]);
  expect(await f.rpc("library.get", { bookId })).toMatchObject({ requestedByMe: false,
    book: { playback: { audio: { manifestationId }, ebook: null } } });
});

test("S4 book ownership beyond the first request page uses the exact viewer claim", async () => {
  await using f = await videoFixture();
  const books = Array.from({ length: 101 }, (_, i) =>
    f.repo.catalog.createBook({ title: "Atlas " + i, author: "A", addedByUserId: f.one }));
  const page = await f.rpc("requests.list", { family: "book", limit: 100 });
  if (!("catalog" in page)) throw Error("Missing book request catalog");
  const rows = bookRequests(page.catalog);
  expect(rows).toHaveLength(100);
  const claim = bookClaims(rows, !!page.nextCursor);
  expect(claim(rows[0]!.id)).toBe(true);
  const book = books.find(b => !rows.some(row => row.id === b.id))!;
  expect(claim(book.id)).toBeUndefined();
  const input = { bookId: book.id };
  const detail = await f.rpc("library.get", input);
  if (!("book" in detail)) throw Error("Missing book");
  expect(bookViewer(detail.book.playback, detail.requestedByMe)).toMatchObject({ canWithdraw: true, canRequest: false });
  expect(await f.rpc("library.get", input, "two")).toMatchObject({ requestedByMe: false });
  await f.rpc("library.withdraw", input);
  expect(await f.rpc("library.get", input)).toMatchObject({ requestedByMe: false });
});

test("S4 another viewer cannot block or expose my requests", async () => {
  await using f = await videoFixture();
  const selection = { tmdbId: 70, seasonNumbers: [1] };
  const { request: first } = await f.rpc("tv.request", selection);
  expect((await seasons(f, "one"))[0]).toMatchObject({ wantedByMe: true, canRequest: false });
  expect((await seasons(f, "two"))[0]).toMatchObject({ wantedByMe: false, canRequest: true });
  expect(await cards(f, "two")).toEqual([]);
  expect(await f.rpc("tv.details", { tmdbId: 70 }, "two")).toMatchObject({ showId: null });
  expect((await f.send("catalog.tvEntry", { entryId: first.entryId }, "two")).error?.code).toBe(-32602);
  const { request: second } = await f.rpc("tv.request", selection, "two");
  expect(second.requestId).not.toBe(first.requestId);
  expect(second.targetId).toBe(first.targetId);
  expect((await seasons(f, "two"))[0]?.canRequest).toBe(false);
  for (const method of ["tv.myRequest", "tv.withdraw", "tv.retryMyRequest"]) {
    expect((await f.send(method, { requestId: first.requestId }, "two")).error?.code).toBe(-32003);
  }
  expect((await f.rpc("catalog.tvEntry", { entryId: first.entryId }, "two")).requests.map(r => r.id))
    .toEqual([second.requestId]);
  await f.rpc("tv.withdraw", { requestId: second.requestId }, "two");
  expect((await seasons(f, "two"))[0]?.canRequest).toBe(true);
  expect(await cards(f, "two")).toEqual([]);
  expect((await cards(f, "one"))[0]?.viewer).toMatchObject({ wantedByMe: true, outstanding: true });
  const { request } = await f.rpc("movies.request", film);
  expect((await f.rpc("movies.get", film, "two")).requests).toEqual([]);
  expect((await f.send("requests.withdraw", { requestId: request.id }, "two")).error?.code).toBe(-32003);
  expect(await cards(f, "two")).toEqual([]);
});
