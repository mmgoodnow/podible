import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { createPodibleFetchHandler } from "../../src/http";
import { hashSessionToken } from "../../src/auth";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import { testWorker } from "../fixtures/native-worker";
import {
  createFixtureMovieServices,
  fixtureMovie,
} from "../fixtures/movie-services";

test("user-safe movie RPC shares acquisition, protects opaque offers and reports real worker readiness", async () => {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-rpc-")),
  );
  const db = new Database(path.join(root, "app.sqlite"));
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/data/view",
  };
  repo.settings.updateSettings(settings);
  const fixture = createFixtureMovieServices(root);
  fixture.addOffer("rpc-fixture", 1280);
  using ports = videoProviders({ movie: fixture.services });
  using clock = videoClock(db);
  const users = ["one", "two"].map((username) => {
    const user = repo.identity.upsertUser({
      provider: "local",
      providerUserId: username,
      username,
      isAdmin: false,
    });
    repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
    return user;
  });
  const handler = createPodibleFetchHandler(repo.db, Date.now(), null, {
    movieServices: fixture.services,
  });
  async function rpc(method: string, params: unknown, token = "one") {
    return (await (
      await handler(
        new Request("http://localhost/rpc", {
          method: "POST",
          headers: {
            cookie: `podible_session=${token}`,
            "Content-Type": "application/json",
          },
          body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
        }),
      )
    ).json()) as any;
  }
  const runtime = await testWorker({
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      movieServices: fixture.services,
      onLog() {},
    });
  try {
    const status = await rpc("movies.status", {});
    expect(status.result).not.toHaveProperty("enabled");
    const unauthorized = await rpc(
      "movies.search",
      { query: "fixture" },
      "invalid",
    );
    expect(unauthorized.error.code).toBe(-32001);
    const first = await rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    const again = await rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    const second = await rpc(
      "movies.request",
      { tmdbId: fixtureMovie.tmdbId },
      "two",
    );
    expect(first.result.request.id).toBe(again.result.request.id);
    const acquisitionId = first.result.request.acquisition.id;
    expect(again.result.request.acquisition.id).toBe(acquisitionId);
    expect(second.result.request.acquisition.id).toBe(acquisitionId);
    expect(first.result.request.available).toBe(false);
    expect(
      (await rpc("requests.get", { requestId: first.result.request.id }, "two"))
        .error.code,
    ).toBe(-32003);
    const search = (
      await rpc("requests.searchReleases", {
        requestId: first.result.request.id,
      })
    ).result;
    expect(search.results).toHaveLength(1);
    expect(JSON.stringify(search)).not.toContain("https:");
    expect(
      (
        await rpc(
          "requests.selectRelease",
          {
            requestId: second.result.request.id,
            searchId: search.searchId,
            resultIndex: 0,
          },
          "two",
        )
      ).error.code,
    ).toBe(-32602);
    await rpc("requests.withdraw", { requestId: first.result.request.id });
    expect(repo.operations.get("acquisition:movie:" + acquisitionId)?.status).toBe("ready");
    await runtime.reconcile();
    const deadline = performance.now() + 5000;
    let view: any;
    do {
      view = (
        await rpc(
          "requests.get",
          { requestId: second.result.request.id },
          "two",
        )
      ).result.request;
      if (view.available && view.acquisition?.status === "succeeded") break;
      if (performance.now() > deadline)
        throw new Error("Movie RPC did not become ready");
      clock.advance();
      await Bun.sleep(15);
    } while (true);
    expect(view.state).toBe("available");
    expect(JSON.stringify(view)).not.toContain(root);
    expect(JSON.stringify(view)).not.toContain("fixture.invalid");
    expect(fixture.stats.snatches).toBe(1);
    const trpc = await handler(
      new Request(
        "http://localhost/api/trpc/requests.get?input=" +
          encodeURIComponent(
            JSON.stringify({ requestId: second.result.request.id }),
          ),
        { headers: { cookie: "podible_session=two" } },
      ),
    );
    expect(trpc.status).toBe(200);
    expect(((await trpc.json()) as any).result.data.request.available).toBe(
      true,
    );
    const crossOrigin = await handler(
      new Request("http://localhost/api/trpc/movies.request", {
        method: "POST",
        headers: {
          origin: "https://evil.invalid",
          "content-type": "application/json",
          cookie: "podible_session=one",
        },
        body: "{}",
      }),
    );
    expect(crossOrigin.status).toBe(403);
    expect(users).toHaveLength(2);
    expect(view.stage).toBe("available");
    expect(view.decisionNote).toBeNull();
    expect(view.events.slice(-2)).toMatchObject([{stage:"publishing"},{stage:"available"}]);
    expect(view.acquisition).toMatchObject({status:"succeeded",error:null});
    expect(view.quality?.eligibility).toBe("eligible");
  } finally {
    await runtime.stop();
    db.close();
    await fs.rm(root, { recursive: true, force: true });
  }
}, 10_000);
