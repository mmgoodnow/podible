import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { tmpdir } from "node:os";
import { builtinIdentities } from "@podible/application/formats";
import { initializeApplication } from "../../src/db";
import { librarySelections } from "../../src/db/lifecycle/library";
import * as availability from "../../src/db/lifecycle/availability";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { itemsRouter } from "../../src/rpc/items-router";
import { libraryRouter } from "../../src/rpc/library-router";
import { movieRequestsRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
import { catalogRouter } from "../../src/rpc/catalog-router";
import { bindCatalogs } from "../../src/runtime/family-host";
import { album, albumIntegrations, tracks, workId } from "../fixtures/album";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { testStores } from "../fixtures/stores";
import { publishRailMovie, publishRailTv } from "../fixtures/home-rails-data";

test("unqualified book pages share one verified selection for status, options and asset metadata", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const rpc = rpcContext(repo, rpcToken(repo, "reader"));
  const { list, get } = libraryRouter.routes;
  const first = repo.catalog.createBook({ title: "Tales I", author: "Writer" });
  const second = repo.catalog.createBook({ title: "Tales II", author: "Writer" });
  function add(bookId: number, preferredScore: number) {
    const { id } = repo.assets.addManifestation({ bookId, kind: "audio", preferredScore });
    repo.assets.addAsset({ bookId, manifestationId: id, kind: "single", mime: "audio/mpeg", totalSize: 10,
      files: [{ path: "/reader/" + id, size: 10, start: 0, end: 9, durationMs: 50 }] });
    return id;
  }
  const alternate = add(first.id, -1);
  const selected = add(first.id, 1);
  add(first.id, -2);
  add(second.id, 1);
  using verified = spyOn(availability, "verifiedSelection");
  expect(await rpc.execute(list, { q: "Tales" })).toMatchObject({ items: [
    { id: second.id, audioStatus: "imported" },
    { id: first.id, audioStatus: "imported", playback: { audio: { manifestationId: selected },
      audioOptions: [{ manifestationId: selected }, { manifestationId: alternate }] } },
  ] });
  expect(verified).toHaveBeenCalledTimes(1);
  db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=?", ["book:" + selected]);
  expect(await rpc.execute(get, { bookId: first.id })).toMatchObject({
    book: { audioStatus: "wanted", playback: { audio: null, audioOptions: [{ manifestationId: alternate }] } },
    assets: [{ mime: "audio/mpeg" }],
  });
  db.run("UPDATE lifecycle_works SET family='unknown' WHERE id=?", ["book:" + first.id]);
  expect(await rpc.execute(get, { bookId: first.id })).toMatchObject({
    book: { playback: { audio: null, audioOptions: [] } }, assets: [],
  });
  expect(await rpc.execute(list, { family: "book" })).toMatchObject({ catalog: [{ workId: "book:" + second.id }] });
});

test("viewer request pages verify all targets in one selection and exclude misattributed video from home", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "Viewer", isAdmin: false });
  const rpc = rpcContext(repo, rpcToken(repo, user.id));
  for (const id of [810, 811]) {
    publishRailMovie(repo, db, user.id, id, "Movie " + id, "2025-01-01");
    publishRailTv(repo, db, user.id, id, "Show " + id, "2025-01-01", "2024-01-01");
  }
  using verified = spyOn(availability, "verifiedSelection");
  async function check(available: boolean) {
    verified.mockClear();
    expect(await rpc.execute(movieRequestsRouter.routes.list, {})).toMatchObject({ requests: [{ available }, { available }] });
    expect(verified).toHaveBeenCalledTimes(1);
    verified.mockClear();
    const card = { availableEpisodes: available ? 1 : 0 };
    expect(await rpc.execute(tvRouter.routes.myRequests, {})).toMatchObject({ requests: [card, card] });
    expect(verified).toHaveBeenCalledTimes(1);
    expect(await rpc.execute(tvRouter.routes.requestCards, {})).toMatchObject({ requests: [card, card] });
    const recent = await rpc.execute(catalogRouter.routes.recent, {});
    expect(recent.movies).toHaveLength(available ? 2 : 0);
    expect(recent.tv).toHaveLength(available ? 2 : 0);
  }
  await check(true);
  db.run("UPDATE lifecycle_works SET family='unknown'");
  await check(false);
});

test("library storage rejects a structural copy of the registration before running SQL", () => {
  using db = new Database(":memory:");
  using query = spyOn(db, "query");
  expect(() => librarySelections(db, { ...builtinIdentities[0] }, 1, {}, false)).toThrow("Unsupported");
  expect(query).not.toHaveBeenCalled();
});

test("opaque item requests cannot bypass product admission or store an unregistered format", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { clients, policy } = albumIntegrations(tmpdir());
  const itemServices = bindCatalogs(linkFamilies([...productionFamilies, orderedRegistration(policy)], clients));
  const rpc = rpcContext(repo, rpcToken(repo, "reader"), { itemServices });
  using lookup = spyOn(policy.sources, "lookup");
  const changes = () => db.query("SELECT total_changes()").values();
  const before = changes();
  for (const family of ["book", "books", "movie", "movies", "tv", "unknown"]) {
    await expect(rpc.execute(itemsRouter.routes.request, { ...album, family })).rejects.toThrow("Unsupported");
  }
  expect(lookup).not.toHaveBeenCalled();
  using resolve = spyOn(itemServices.families[0]!, "resolve").mockResolvedValueOnce({
    workId, items: [{ ...tracks[0]!, format: "movie" }],
  });
  await expect(rpc.execute(itemsRouter.routes.request, album)).rejects.toThrow("format");
  expect(changes()).toEqual(before);
});

test("pending items are displayed only for their owner through the registered family", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { clients, policy } = albumIntegrations(tmpdir());
  const itemServices = bindCatalogs(linkFamilies([...productionFamilies, orderedRegistration(policy)], clients));
  const token = rpcToken(repo, "reader");
  const owner = rpcContext(repo, token, { itemServices });
  const other = rpcContext(repo, rpcToken(repo, "admin"), { itemServices });
  const ordinary = rpcContext(repo, token);
  const { requestId } = await owner.execute(itemsRouter.routes.request, album);
  const params = { family: album.family };
  const detail = { ...params, workId };
  const { list, get } = libraryRouter.routes;
  const requests = movieRequestsRouter.routes.list;
  using display = spyOn(policy.sources, "display");
  expect(await owner.execute(list, params)).toMatchObject({ catalog: [] });
  expect(await other.execute(requests, params)).toMatchObject({ catalog: [] });
  await expect(other.execute(get, detail)).rejects.toThrow("not found");
  await expect(ordinary.execute(requests, params)).rejects.toThrow("not found");
  await expect(owner.execute(list, { family: "books" })).rejects.toThrow("not found");
  expect(display).not.toHaveBeenCalled();
  const catalog = tracks.map(({ id }, position) => ({
    itemId: id, position, requestIds: [requestId], requestedByMe: true, files: [], ready: false,
  }));
  expect(await owner.execute(requests, params)).toMatchObject({ catalog });
  expect(await owner.execute(get, detail)).toMatchObject({ catalog });
  expect(display).toHaveBeenCalledTimes(2 * tracks.length);
});
