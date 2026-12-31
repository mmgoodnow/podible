import { traceFixture } from "./engine-history";
import { Database } from "bun:sqlite";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices } from "./movie-services";
import { fixtureServices } from "./tv-services";
import type { TvCatalogEntry } from "../../src/tv/types";
import { videoClock, videoProviders } from "./video-providers";
import { testStores, type TestStores } from "./stores";
import { deliverNextNotification } from "../../src/notifications/delivery";
import type { NotificationFetch } from "../../src/notify";
import { defaultSettings } from "@podible/application/settings";
import { expect } from "bun:test";

export async function fixture(show?: TvCatalogEntry) {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "podible-notifications-")));
  const database = path.join(root, "app.sqlite");
  const db = openDatabase(database);
  const repo = testStores(traceFixture(db));
  const user = (name: string, isAdmin = false) => repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name, isAdmin });
  const settings = repo.settings.ensureSettings();
  Object.assign(settings.movies, { managedRoot: root, plexViewPath: "/plex/movies" });
  Object.assign(settings.tv, { managedRoot: root, plexViewPath: "/plex/tv" });
  repo.settings.updateSettings(settings);
  const film = createFixtureMovieServices(root), tv = fixtureServices(root, undefined, show);
  const clock = videoClock(db);
  const run = async (until?: () => boolean) => {
    using ports = videoProviders({ movie: film.services, tv: tv.services, entry: () => repo.tv.entries()[0]! });
    const tick = operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings(),
      movieServices: film.services, tvServices: tv.services, downloadNetworkAvailable: async () => true });
    for (let turn = 0; turn < 32; turn++) {
      if (until?.()) return;
      clock.advance();
      if (!await tick()) {
        if (!until) return;
        throw Error("Worker stopped before the expected publication");
      }
    }
    throw Error("Publication did not settle");
  };
  return { db, database, repo, user, root, film, tv, run, close: async () => {
    clock[Symbol.dispose]();
    db.close();
    await rm(root, { recursive: true, force: true });
  } };
}

export const movie = { tmdbId: 406, title: "Private Movie", originalTitle: "Private Movie", year: 2024, overview: "", originalLanguage: "en", imdbId: null, posterUrl: null };
export const addressFor = (user: { id: number }) => `user-${user.id}@example.test`;

export function configureDelivery(repo: TestStores, users: { id: number }[], delivery: "live" | "dry-run" = "live") {
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), notifications: defaultSettings({ notifications: {
    delivery,
    email: { host: "smtp.example.test", from: "podible@example.test", recipients: users.map(user => `${user.id}=${addressFor(user)}`).join("\n") },
    pushover: { enabled: true, lifecycleEnabled: true, apiToken: "fake", userKey: "owner-key" },
  } }).notifications });
}

export function pendingDeliveries(db: Database) {
  return db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:delivery:v1:pending:*'").all();
}

export async function drainDeliveries(repo: TestStores, count: number) {
  const emails: { to: string[]; subject: string; text: string }[] = [], pushes: URLSearchParams[] = [];
  const fetcher: NotificationFetch = async (url, request) => {
    expect(url).toBe("https://api.pushover.net/1/messages.json");
    pushes.push(new URLSearchParams(String(request?.body)));
    return Response.json({ status: 1 });
  };
  const tick = () => deliverNextNotification(repo.notifications.delivery, { fetcher, async smtp(target, message) {
    emails.push({ to: [target.to], subject: message.subject, text: message.text });
    return true;
  } });
  for (let i = 0; i < count; i++) expect(await tick()).toEqual({ state: "accepted" });
  expect(await tick()).toBeNull();
  return { emails, pushes };
}
