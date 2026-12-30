import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { immediateTransaction } from "../db-transaction";
import { parseNotificationSettings, recipientAddresses, type AppSettings } from "@podible/application/settings-schema";

const prefix = "notifications:delivery:v1:";
const pending = prefix + "pending:";
const done = prefix + "done:";
const leaseMs = 30_000;
const lifetimeMs = 12 * 60 * 60_000;
const maxDeliveryAttempts = 6;
type Settings = AppSettings["notifications"];
type Message = { title: string; message: string };
export type EmailNotice = { id: string; userId: number; title: string; episode: string | null };
type Fulfillment = { item: string; title: string; episode?: string; watchers?: number[] };
type PendingDelivery = {
  message: Message;
  binding: string;
  attempts: number;
  expiresAt: number;
  inFlight: boolean;
  possiblyAccepted: boolean;
} & ({ channel: "email"; userId: number } | { channel: "pushover" });
export type DeliveryClaim = { id: string; delivery: PendingDelivery };
type TerminalOutcome = {
  state: "accepted" | "skipped" | "failed" | "unknown";
  reason?: string;
};
export type DeliveryOutcome = TerminalOutcome | { state: "retry"; reason: string; at: number };

const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const iso = (time: number) => new Date(time).toISOString();
const clean = (value: string) => value.replace(/\s+/g, " ").trim();

export function emailTarget(settings: Settings, to: string | undefined) {
  const { host, port, security, username, password } = settings.email;
  const from = settings.email.from.trim();
  if (!to || !from || !host || Boolean(username) !== Boolean(password)) return null;
  return { from, to, host, port, security, username, password,
    binding: hash(["smtp", from, to, host, port, security, username, password]) };
}

export function pushoverTarget(settings: Settings) {
  const { enabled, lifecycleEnabled, apiToken, userKey } = settings.pushover;
  return enabled && lifecycleEnabled && apiToken.trim() && userKey.trim()
    ? { binding: hash([apiToken.trim(), userKey.trim()]) } : null;
}

export class NotificationOutbox {
  constructor(private db: Database, private beforeWrite: () => void) {}

  settings(): Settings {
    const row = typedGet(this.db, dbSql.selectFrom("settings").select("value_json").where("id", "=", 1));
    return parseNotificationSettings(row ? JSON.parse(row.value_json)?.notifications : undefined);
  }

  hasUser(id: number): boolean {
    return !!typedGet(this.db, dbSql.selectFrom("users").select("id").where("id", "=", id));
  }

  /** Only newly available items belong here. A viewer may have several requests and a watch. */
  fulfilled(identity: string, owner: Message, items: Fulfillment[], destination: "Podible" | "Plex", now = new Date().toISOString()) {
    if (!this.db.inTransaction) throw new Error("Fulfillment requires the publication transaction");
    if (!items.length) return;
    const recipients = new Map(items.map(row => [row.item, new Set(row.watchers)]));
    const requests = typedAll(this.db, sql<{item_id:string; user_id:number}>`
      SELECT d.item_id,d.user_id FROM lifecycle_demands d JOIN json_each(${JSON.stringify([...recipients.keys()])}) ids ON ids.value=d.item_id
      WHERE d.withdrawn_at IS NULL AND d.source='direct' AND d.user_id IS NOT NULL`);
    for (const row of requests) recipients.get(row.item_id)!.add(row.user_id);
    const notices = items.flatMap(({item,title,episode}) => [...recipients.get(item)!].map(userId => ({
      userId,title,episode:episode ?? null,id:hash([identity,item,userId]),
    })));
    this.enqueue(identity,owner,notices,now,destination);
  }

  enqueue(identity: string, ownerMessage: Message | null, notices: EmailNotice[], now: string, destination = "Plex") {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const eventId = hash(identity), eventKey = prefix + "event:" + eventId;
      const settings = this.settings();
      const mode = settings.delivery === "live" ? "live" : "dry-run";
      const inserted = typedRun(this.db, dbSql.insertInto("app_state").values({ key: eventKey, value_json: JSON.stringify({ mode }), updated_at: now })
        .onConflict(c => c.column("key").doNothing()));
      if (!inserted.changes || mode !== "live") return;

      const addresses = recipientAddresses(settings.email.recipients);
      const initial = { attempts: 0, expiresAt: Date.parse(now) + lifetimeMs, inFlight: false, possiblyAccepted: false };
      const jobs: { id: string; job: PendingDelivery }[] = [];
      for (const notice of notices) {
        const target = emailTarget(settings, addresses?.get(notice.userId));
        if (!target) continue;
        const title = clean(notice.title), episode = notice.episode && clean(notice.episode);
        jobs.push({ id: hash(["email", notice.id]), job: {
          ...initial, channel: "email", userId: notice.userId, binding: target.binding,
          message: { title: `Available in ${destination}: ${title}`, message: `${episode ? `${title} - ${episode}` : title} is now available in ${destination}.` },
        } });
      }
      const owner = pushoverTarget(settings);
      if (owner && ownerMessage) jobs.push({ id: hash(["pushover", eventId]), job: {
        ...initial, channel: "pushover", binding: owner.binding, message: ownerMessage,
      } });
      if (jobs.length) typedRun(this.db, sql`INSERT INTO app_state(key,value_json,updated_at)
        SELECT ${pending} || json_extract(value,'$.id'),json_extract(value,'$.job'),${now} FROM json_each(${JSON.stringify(jobs)})`);
    });
  }

  claim(now: number): DeliveryClaim | null {
    const at = iso(now);
    const next = () => typedGet(this.db, dbSql.selectFrom("app_state").select(["key", "value_json", "updated_at"])
      .where("key", ">=", pending).where("key", "<", pending + "~").where("updated_at", "<=", at)
      .orderBy("updated_at").orderBy("key").limit(1).$narrowType<{ key: string }>());
    if (!next()) return null; // Avoid taking the SQLite write lock on idle ticks.
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const row = next();
      if (!row) return null;
      const id = row.key.slice(pending.length), delivery = JSON.parse(row.value_json) as PendingDelivery;
      // Neither transport can guarantee deduplication if the worker stopped mid-send.
      if (delivery.inFlight || delivery.attempts >= maxDeliveryAttempts || now >= delivery.expiresAt) {
        this.finish(id, delivery, { state: delivery.inFlight || delivery.possiblyAccepted ? "unknown" : "failed", reason: "retry_window_closed" }, now);
        return null;
      }
      delivery.attempts++;
      delivery.inFlight = true;
      typedRun(this.db, dbSql.updateTable("app_state")
        .set({ value_json: JSON.stringify(delivery), updated_at: iso(now + leaseMs) }).where("key", "=", row.key));
      return { id, delivery };
    });
  }

  settle({ id, delivery }: DeliveryClaim, outcome: DeliveryOutcome, now: number): DeliveryOutcome | null {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const row = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", pending + id));
      const current = row && JSON.parse(row.value_json) as PendingDelivery;
      if (!current || !current.inFlight || current.attempts !== delivery.attempts) return null;
      const possiblyAccepted = current.possiblyAccepted;
      if (outcome.state === "retry" && delivery.attempts < maxDeliveryAttempts && outcome.at < delivery.expiresAt) {
        typedRun(this.db, dbSql.updateTable("app_state").set({
            value_json: JSON.stringify({ ...current, inFlight: false, possiblyAccepted }), updated_at: iso(outcome.at),
          }).where("key", "=", pending + id));
        return outcome;
      }
      const state = outcome.state === "accepted" ? "accepted" : possiblyAccepted ? "unknown" : outcome.state === "retry" ? "failed" : outcome.state;
      const terminal: TerminalOutcome = outcome.reason ? { state, reason: outcome.reason } : { state };
      this.finish(id, current, terminal, now);
      return terminal;
    });
  }

  private finish(id: string, delivery: PendingDelivery, outcome: TerminalOutcome, now: number) {
    typedRun(this.db, dbSql.insertInto("app_state").values({
        key: done + id, value_json: JSON.stringify({ channel: delivery.channel, attempts: delivery.attempts, ...outcome }),
        updated_at: iso(now),
      }));
    typedRun(this.db, dbSql.deleteFrom("app_state").where("key", "=", pending + id));
  }
}
