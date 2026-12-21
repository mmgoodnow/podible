import { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { initializeManagedContent } from "../../src/media/library-view";
import { testStores, type TestStores } from "./stores";
import { deliverNextNotification } from "../../src/notifications/delivery";
import type { NotificationFetch } from "../../src/notify";
import { defaultSettings } from "@podible/application/settings";
import { expect } from "bun:test";

export async function fixture() {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "podible-notifications-")));
  const database = path.join(root, "app.sqlite");
  const db = openDatabase(database);
  const repo = testStores(db);
  const user = (name: string, isAdmin = false) => repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name, isAdmin });
  const roots = { contentRoot: path.join(root, "objects"), viewRoot: path.join(root, "movies"), serverViewRoot: "/plex/movies" };
  await initializeManagedContent(roots.contentRoot);
  const file = async () => {
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    const destination = path.join(roots.contentRoot, relativePath);
    await mkdir(path.dirname(destination), { recursive: true });
    await writeFile(destination, "media", { mode: 0o444 });
    return { id, relativePath, sizeBytes: 5, probe: {} };
  };
  return { db, database, repo, user, root, roots, file, close: async () => { db.close(); await rm(root, { recursive: true, force: true }); } };
}

export const movie = { tmdbId: 406, title: "Private Movie", originalTitle: "Private Movie", year: 2024, overview: "", originalLanguage: "en", imdbId: null, posterUrl: null };
export const verified = { scan: async () => {}, verify: async () => true };
export const addressFor = (user: { id: number }) => `user-${user.id}@example.test`;

export function configureDelivery(repo: TestStores, users: { id: number }[], delivery: "live" | "dry-run" = "live") {
  repo.settings.updateSettings(defaultSettings({ notifications: {
    delivery,
    email: { host: "smtp.example.test", from: "podible@example.test", recipients: users.map(user => `${user.id}=${addressFor(user)}`).join("\n") },
    pushover: { enabled: true, lifecycleEnabled: true, apiToken: "fake", userKey: "owner-key" },
  } }));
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
