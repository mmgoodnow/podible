import { pendingVideo } from "../fixtures/video-state";
import { forMovieAdmission, forRequestTvSelection } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, test } from "bun:test";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { PlexTvLibrary } from "../../src/tv/plex";
import { requestTvSelection } from "../../src/tv/service";
import type { TvCatalogEntry } from "../../src/tv/types";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixture, movie, addressFor, configureDelivery, pendingDeliveries, drainDeliveries } from "../fixtures/notifications";

test("notification destinations are admin-only and survive a legacy settings update", async () => {
  const f = await fixture();
  try {
    const admin = f.user("admin", true), user = f.user("user");
    configureDelivery(f.repo, [user]);
    for (const account of [admin, user]) f.repo.identity.createSession(account.id, hashSessionToken(`notify-${account.username}`), null, "browser");
    const handler = createPodibleFetchHandler(f.repo.db, Date.now(), null);
    const rpc = async (method: string, params: object, username: string) => {
      const response = await handler(new Request("http://localhost/rpc", { method: "POST",
        headers: { "Content-Type": "application/json", Cookie: `podible_session=notify-${username}` },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }));
      return await response.json() as { result?: ReturnType<typeof defaultSettings>; error?: { code: number } };
    };
    expect((await rpc("settings.get", {}, "user")).result).toBeUndefined();
    const { result: saved } = await rpc("settings.get", {}, "admin");
    if (!saved) throw new Error("admin settings unavailable");
    expect(saved.notifications.email.recipients).toBe(`${user.id}=${addressFor(user)}`);
    const legacy = { ...saved, notifications: { pushover: { enabled: true, apiToken: "fake", userKey: "owner-key" } } };
    const { result: updated } = await rpc("settings.update", { settings: legacy }, "admin");
    expect(updated?.notifications).toEqual(saved.notifications);
    const invalid = { ...saved, notifications: { ...saved.notifications,
      email: { ...saved.notifications.email, recipients: "1=a@example.test\n1=b@example.test" } } };
    expect((await rpc("settings.update", { settings: invalid }, "admin")).error?.code).toBe(-32602);
    expect(f.repo.settings.ensureSettings().notifications).toEqual(saved.notifications);
  } finally { await f.close(); }
});

test("movie publication atomically queues email and Pushover once, including a watch, without an inbox", async () => {
  const f = await fixture();
  const { db, repo } = f;
  try {
    const owner = f.user("owner"), watcher = f.user("watcher"), stranger = f.user("stranger", true);
    const withdrawn = f.user("withdrawn"), imported = f.user("imported");
    configureDelivery(repo, [owner, watcher, stranger, withdrawn, imported]);
    for (const user of [owner, watcher, stranger]) repo.identity.createSession(user.id, hashSessionToken(`notify-${user.username}`), null, "browser");
    const handler = createPodibleFetchHandler(repo.db, Date.now(), null);
    const rpc = async (method: string, params: object, username?: string) => {
      const response = await handler(new Request("http://localhost/rpc", { method: "POST",
        headers: { "Content-Type": "application/json", ...(username ? { Cookie: `podible_session=notify-${username}` } : {}) },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: `notifications.${method}`, params }) }));
      expect(response.headers.get("Cache-Control")).toBe("no-store");
      return await response.json() as { result?: unknown; error?: { code: number } };
    };
    const title = { kind: "movie", tmdbId: movie.tmdbId } as const;
    expect((await rpc("watchStatus", title)).error?.code).toBe(-32001);
    expect((await rpc("list", {}, "owner")).error?.code).toBe(-32601);
    expect((await rpc("markRead", { id: "a".repeat(64) }, "owner")).error?.code).toBe(-32601);
    expect((await rpc("setWatch", { ...title, enabled: true }, "watcher")).result).toEqual({ status: "unavailable" });
    const request = repo.movies.request(owner.id, movie, policy);
    const dropped = repo.movies.request(withdrawn.id, movie, policy);
    repo.movies.withdrawRequest(dropped.requestId);
    const legacy = repo.movies.request(imported.id, movie, policy, { instance:"fixture", externalRequestId:1 });
    repo.movieSeerr.start("fixture", 0, "0");
    db.query("INSERT INTO movie_request_origins VALUES ('fixture',1,?,'{}','fixture')").run(legacy.requestId);
    expect((await rpc("watchStatus", title, "watcher")).result).toEqual({ status: "eligible" });
    expect((await rpc("setWatch", { ...title, enabled: true }, "watcher")).result).toEqual({ status: "watching" });
    expect((await rpc("setWatch", { ...title, enabled: true, userId: stranger.id }, "watcher")).error?.code).toBe(-32602);
    expect(repo.movies.requests(watcher.id)).toEqual([]);

    f.film.addOffer("film", 1920, false, undefined, movie.title + " 2024 1080p WEB");
    queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial");
    f.film.setPlexVerified(false);
    await f.run(() => f.film.stats.scans > 0);
    expect(repo.movies.target(request.targetId)?.active_version_id).toBeNull();
    expect(pendingDeliveries(db)).toEqual([]);
    f.film.setPlexVerified(true);
    db.exec(`CREATE TRIGGER fail_delivery_write BEFORE INSERT ON app_state
      WHEN NEW.key GLOB 'notifications:delivery:v1:pending:*' BEGIN SELECT RAISE(ABORT, 'outbox write failed'); END`);
    await expect(f.run()).rejects.toThrow("outbox write failed");
    // Verification already committed. Retry only the failed notice receipt.
    const selected = repo.movies.target(request.targetId)!.active_version_id;
    expect(selected).not.toBeNull();
    expect(repo.notifications.watchStatus(watcher.id, title)).toBe("watching");
    expect(pendingDeliveries(db)).toEqual([]);
    expect(db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:delivery:v1:event:*'").all()).toEqual([]);
    db.exec("DROP TRIGGER fail_delivery_write");
    await f.run();
    expect(repo.movies.target(request.targetId)!.active_version_id).toBe(selected);
    expect(f.film.stats.snatches).toBe(1);
    expect(pendingVideo(repo.movies)).toHaveLength(0);
    expect(repo.notifications.watchStatus(watcher.id, title)).toBe("unavailable");
    expect(db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:inbox:*'").all()).toEqual([]);

    await f.run();
    const reopened = openDatabase(f.database);
    try {
      const { emails, pushes } = await drainDeliveries(testStores(reopened), 3);
      expect(emails.map(email => email.to[0]).sort()).toEqual([addressFor(owner), addressFor(watcher)].sort());
      for (const email of emails) {
        expect(email.subject).toContain(movie.title);
        expect(email.text).toBe(`${movie.title} is now available in Plex.`);
      }
      expect(pushes).toHaveLength(1);
      expect(pushes[0]?.get("user")).toBe("owner-key");
      expect(pushes[0]?.get("message")).toBe(movie.title);
    } finally { reopened.close(); }
    await f.run();
    expect(pendingDeliveries(db)).toEqual([]);
  } finally { await f.close(); }
});

const show: TvCatalogEntry = {
  key: "tvdb:520", tvdbId: 520, tmdbId: 500, title: "Private Series", aliases: [], year: 2024, anime: false, relations: [],
  episodes: [0, 1, 2].map(season => ({ key: `tvdb:${52001 + season}`, title: `Episode ${season}`, airDate: "2024-01-01",
    runtimeMinutes: 25, numbering: [{ scheme: "tvdb:aired", season, episode: 1, absolute: null }] })),
};

test("an individual native special notifies only its owner after exact Plex verification", async () => {
  const catalog = fixtureTvCatalog(), entry = catalog.entry();
  const first = entry.episodes[0]!;
  entry.episodes.push({ ...first, key: "tvdb:7010", title: "Another Special",
    refs: [{ provider: "tvdb", id: "7010", source: "verified-catalog" }],
    numbering: [{ ...first.numbering[0]!, episode: 2 }] });
  catalog.setEntry(entry);
  const f = await fixture(entry);
  try {
    const { repo } = f;
    const owner = f.user("special-owner"), other = f.user("different-special-owner"), admin = f.user("unrelated-admin", true);
    configureDelivery(repo, [owner, other, admin]);
    const one = await requestTvSelection(forRequestTvSelection(repo), catalog.catalog, owner.id, { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] });
    const two = repo.tv.requestNativeSelection(other.id, entry, policy, [], ["tvdb:7010"], ["tvdb:7010"]);
    expect(repo.tv.requestById(one.requestId)?.request_key).toBe('native-seasons:70:[]:["tvdb:7000"]');
    expect(repo.tv.requestedEpisodes(one.requestId).map(ep => ep.key)).toEqual(["tvdb:7000"]);
    expect(two.targetId).toBe(one.targetId);

    f.tv.addRelease("special", ["tvdb:7000"]);
    let serverPath = "", checks = 0;
    let plexEpisode = "7010", wrongPath = false;
    const library = new PlexTvLibrary({ url: "https://plex.invalid", token: "fixture", sectionId: "3" }, (async input => {
      const route = new URL(String(input)).pathname;
      if (route === "/library/sections/3/all")
        return Response.json({ MediaContainer: { Metadata: [{ ratingKey: "show", Guid: [{ id: "tvdb://700" }] }] } });
      expect(route).toBe("/library/metadata/show/allLeaves");
      const file = serverPath;
      return Response.json({ MediaContainer: { Metadata: [{ ratingKey: "special", parentIndex: 0, index: 1,
        Guid: [{ id: `tvdb://${plexEpisode}` }], Media: [{ Part: [{ file: wrongPath ? `${file}.wrong` : file }] }] }] } });
    }) as typeof fetch);
    f.tv.services.library.verify = async (series, files) => {
      checks++;
      serverPath = files[0]!.serverPath;
      return library.verify(series, files);
    };
    await f.run(() => checks === 1);
    expect(pendingDeliveries(f.db)).toEqual([]);
    plexEpisode = "7000";
    wrongPath = true;
    await f.run(() => checks === 2);
    expect(pendingDeliveries(f.db)).toEqual([]);
    wrongPath = false;
    await f.run();
    expect(repo.tv.activeEpisodes(one.targetId).map(row => row.episode_id)).toEqual(one.episodeIds);
    const { emails } = await drainDeliveries(repo, 2);
    expect(emails).toEqual([{ to: [addressFor(owner)], subject: `Available in Plex: ${entry.title}`,
      text: `${entry.title} - S00E01: Special is now available in Plex.` }]);
  } finally { await f.close(); }
});

test("TV notices match exact episode membership, keep remaining watches, and never enqueue work", async () => {
  const f = await fixture(show);
  try {
    const { repo } = f;
    const specialOwner = f.user("special"), regularOwner = f.user("regular"), laterOwner = f.user("later");
    const watcher = f.user("watcher"), cancelled = f.user("cancelled");
    configureDelivery(repo, [specialOwner, regularOwner, laterOwner, watcher, cancelled]);
    const [special, regular, later] = show.episodes.map(ep => ep.key) as [string, string, string];
    const one = repo.tv.requestNativeSelection(specialOwner.id, show, policy, [], [special], [special]);
    const two = repo.tv.requestNativeSelection(regularOwner.id, show, policy, [1], [], [regular]);
    const title = { kind: "tv", tmdbId: show.tmdbId! } as const;
    expect(repo.notifications.setWatch(watcher.id, title, true)).toBe("watching");
    expect(repo.notifications.setWatch(watcher.id, title, true)).toBe("watching");
    expect(repo.notifications.setWatch(cancelled.id, title, true)).toBe("watching");
    expect(repo.notifications.setWatch(cancelled.id, title, false)).toBe("eligible");
    expect(repo.tv.requests(watcher.id)).toEqual([]);
    expect(f.db.query("SELECT count(*) AS n FROM operations").get()).toEqual({ n: 0 });
    const three = repo.tv.requestNativeSelection(laterOwner.id, show, policy, [2], [], [later]);
    const obtain = (request: typeof one, key: string) => {
      f.tv.clearOffers();
      f.tv.addRelease("release-" + request.requestId, [key]);
      repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: request.episodeIds });
    };
    obtain(three, later);
    await f.run();
    const laterDelivery = await drainDeliveries(repo, 2);
    expect(laterDelivery.emails.map(email => email.to[0])).toEqual([addressFor(laterOwner)]);
    expect(laterDelivery.emails[0]?.text).toContain("S02E01: Episode 2");
    const scans = f.tv.stats.scans;
    f.tv.setPlexVerified(false);
    obtain(one, special);
    await f.run(() => f.tv.stats.scans > scans);
    expect(pendingDeliveries(f.db)).toEqual([]);
    f.tv.setPlexVerified(true);
    await f.run();
    const specialDelivery = await drainDeliveries(repo, 3);
    expect(specialDelivery.emails.map(email => email.to[0]).sort()).toEqual([specialOwner, watcher].map(addressFor).sort());
    expect(specialDelivery.emails.every(email => email.text.includes("S00E01: Episode 0"))).toBe(true);
    expect(repo.notifications.watchStatus(watcher.id, title)).toBe("watching");
    obtain(two, regular);
    await f.run();
    const regularDelivery = await drainDeliveries(repo, 3);
    expect(regularDelivery.emails.map(email => email.to[0]).sort()).toEqual([regularOwner, watcher].map(addressFor).sort());
    expect(regularDelivery.emails.every(email => email.text.includes("S01E01: Episode 1"))).toBe(true);
    expect(repo.notifications.watchStatus(watcher.id, title)).toBe("unavailable");
  } finally { await f.close(); }
});

test("a verified TV pack sends one notice per viewer listing only their episodes", async () => {
  const f = await fixture(show);
  try {
    const { repo } = f;
    const owner = f.user("owner"), otherOwner = f.user("other-owner"), later = f.user("later-owner");
    const watchers = [f.user("watcher-a"), f.user("watcher-b")];
    configureDelivery(repo, [owner, otherOwner, later, ...watchers]);
    const [special, regular, future] = show.episodes.map(ep => ep.key) as [string, string, string];
    const request = repo.tv.requestNativeSelection(owner.id, show, policy, [1], [special], [special, regular]);
    repo.tv.requestNativeSelection(otherOwner.id, show, policy, [1], [], [regular]);
    const title = { kind: "tv", tmdbId: show.tmdbId! } as const;
    expect(repo.notifications.setWatch(owner.id, title, true)).toBe("watching");
    repo.tv.requestNativeSelection(later.id, show, policy, [2], [], [future]);
    for (const watcher of watchers) expect(repo.notifications.setWatch(watcher.id, title, true)).toBe("watching");

    f.tv.addPack("batch", [special, regular]);
    repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: request.episodeIds });
    // Interrupt the second engine notice. The first viewer and the watches
    // must already be queued, with no speculative mail to the second viewer.
    f.db.exec(`CREATE TEMP TRIGGER fail_second_receipt BEFORE INSERT ON app_state
      WHEN NEW.key GLOB 'notifications:delivery:v1:pending:*' AND NEW.value_json->>'$.userId'=${otherOwner.id}
      BEGIN SELECT RAISE(ABORT, 'second notice interrupted'); END`);
    await expect(f.run()).rejects.toThrow("second notice interrupted");
    expect(pendingDeliveries(f.db)).toHaveLength(4);
    f.db.exec("DROP TRIGGER fail_second_receipt");
    await f.run();
    expect(f.tv.stats.snatches).toBe(1);
    expect(repo.tv.activeEpisodes(request.targetId)).toHaveLength(2);
    expect(repo.notifications.watchStatus(owner.id, title)).toBe("eligible");
    for (const watcher of watchers) {
      expect(repo.notifications.watchStatus(watcher.id, title)).toBe("watching");
    }

    const { emails, pushes } = await drainDeliveries(repo, 5);
    const specialEmails = emails.filter(email => email.text.includes("S00E01"));
    const regularEmails = emails.filter(email => email.text.includes("S01E01"));
    expect(specialEmails.flatMap(email => email.to).sort()).toEqual([owner, ...watchers].map(addressFor).sort());
    expect(regularEmails.flatMap(email => email.to).sort()).toEqual([owner, otherOwner, ...watchers].map(addressFor).sort());
    expect(pushes.map(push => push.get("message"))).toEqual([`${show.title}: S00E01: Episode 0, S01E01: Episode 1`]);
    await f.run();
    expect(pendingDeliveries(f.db)).toEqual([]);
  } finally { await f.close(); }
});
