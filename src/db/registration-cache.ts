import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { sql } from "kysely";
import { z } from "zod";
import { inspectMetainfo } from "../media/metainfo";
import { dbSql, typedGet, typedRun } from "./typed";
import type { TrackerAnnounceState } from "../media/tracker-announce-state";
import type { TransferMetricsRepo } from "../media/transfer-metrics";
import { immediateTransaction } from "../db-transaction";

const namespaces = new WeakMap<Database, object>();

const digest = (key: string) => createHash("sha256").update(key).digest("hex");
export const registrationCacheRef = z.object({
  row: z.number().int().positive(), keyDigest: z.string().length(64), infoHash: z.string().regex(/^[a-f0-9]{40}$/),
}).strict();

// A cache key may contain tracker credentials. Only its fingerprint and an
// untrusted row locator belong in a job. Validate both on every recovery.
export class RegistrationCache {
  constructor(private db: Database, private guard: () => void,
      private announces: Pick<TrackerAnnounceState, "initialize" | "recordFetch" | "currentMetainfo">,
      private metrics: Pick<TransferMetricsRepo, "learnMetainfo">) {}

  get namespace(): object {
    let id = namespaces.get(this.db);
    if (!id) namespaces.set(this.db, id = {});
    return id;
  }

  // A proxy can front many indexers. Never block its entire origin or store URLs here.
  private cooldownKey(provider: string, url: string) {
    const origin = URL.parse(url)?.origin;
    return provider.trim() && origin && origin !== "null"
      ? "metainfo-hold:v1:" + digest(JSON.stringify([origin, provider.trim().toLowerCase()])) : null;
  }

  blockedUntil(provider: string, url: string) {
    const key = this.cooldownKey(provider, url);
    if (!key) return 0;
    const row = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", key));
    return row ? z.number().int().positive().parse(JSON.parse(row.value_json)) : 0;
  }

  defer(provider: string, url: string, delay: number) {
    const key = this.cooldownKey(provider, url);
    if (!key) return;
    immediateTransaction(this.db, this.guard, () => {
      const until = Date.now() + Math.min(86_400_000, Math.max(1000, Math.ceil(delay)));
      if (this.blockedUntil(provider, url) >= until) return;
      const fields = { value_json: JSON.stringify(until), updated_at: new Date().toISOString() };
      typedRun(this.db, dbSql.insertInto("app_state").values({ key, ...fields })
        .onConflict(oc => oc.column("key").doUpdateSet(fields)));
    });
  }

  get(key: string) {
    return typedGet(this.db, dbSql.selectFrom("torrent_cache").selectAll().where("key", "=", key));
  }

  put(input: {
    key: string; provider?: string | null; providerGuid?: string | null; url: string;
    infoHash?: string | null; torrentBytes: Uint8Array; observedFetch?: boolean;
  }) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = new Date().toISOString();
      const provider = input.observedFetch && input.provider;
      if (provider) this.announces.initialize(provider, input.torrentBytes);
      const fields = { provider: input.provider ?? null, provider_guid: input.providerGuid ?? null,
        url: input.url, info_hash: input.infoHash ?? null, torrent_bytes: input.torrentBytes, updated_at: now };
      const row = typedGet(this.db, dbSql.insertInto("torrent_cache")
        .values({ key: input.key, ...fields, created_at: now })
        .onConflict(oc => oc.column("key").doUpdateSet(fields)).returningAll());
      if (!row) throw new Error("Missing cached metadata after write");
      this.metrics.learnMetainfo(input.torrentBytes, fields.provider, now, input.url);
      if (provider) {
        this.announces.recordFetch(provider, input.key, input.torrentBytes);
        const current = this.announces.currentMetainfo(provider, input.torrentBytes);
        if (current !== input.torrentBytes) {
          typedRun(this.db, dbSql.updateTable("torrent_cache").set({ torrent_bytes: current }).where("key", "=", input.key));
          return { ...row, torrent_bytes: current };
        }
      }
      return row;
    });
  }

  // Provider URLs and GUIDs can rotate while the client is processing an add.
  // Neither is a safe key for resuming a specific transfer.
  registration(provider:string, infoHash:string, source?:{torrentBytes:Uint8Array; providerGuid:string|null; url:string}) {
    const key = JSON.stringify(["registration",provider,infoHash]);
    const ref = this.locate(key,provider,infoHash);
    if (ref || !source) return ref;
    inspectMetainfo(source.torrentBytes,infoHash);
    this.put({...source,key,provider,infoHash});
    return this.locate(key,provider,infoHash);
  }

  locate(key: string, provider: string, infoHash: string) {
    const row = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(sql<number>`rowid`.as("id"))
      .where("key", "=", key).where("provider", "=", provider).where("info_hash", "=", infoHash));
    return row ? registrationCacheRef.parse({ row: row.id, keyDigest: digest(key), infoHash }) : null;
  }

  resolve(ref: z.infer<typeof registrationCacheRef>, provider: string) {
    return this.pinned(ref,provider).bytes;
  }

  pinned(ref: z.infer<typeof registrationCacheRef>, provider: string) {
    const row = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(["key","torrent_bytes"])
      .where(sql<number>`rowid`, "=", ref.row).where("provider", "=", provider).where("info_hash", "=", ref.infoHash));
    if (!row?.key || digest(row.key) !== ref.keyDigest) throw new Error("Registration metadata changed");
    const metadata = inspectMetainfo(row.torrent_bytes);
    if (metadata.infoHash !== ref.infoHash) throw new Error("Registration metadata changed");
    return { bytes: row.torrent_bytes, metadata };
  }
}
