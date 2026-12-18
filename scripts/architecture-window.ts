import { snapshotVideo } from "./snapshot-video";
import { pathToFileURL } from "node:url";
import { constants, Database } from "bun:sqlite";
import { existsSync, lstatSync } from "node:fs";
import { z } from "zod";
import { sql } from "kysely";
import { dbSql, typedGet } from "../src/db/typed";

function state(app: Database, key: string): unknown {
  const row = typedGet(app, dbSql.selectFrom("app_state").select("value_json").where("key", "=", key));
  return JSON.parse(row?.value_json ?? "{}");
}

const count = z.number().int().nonnegative();
const histogram = z.object({ complete_to_ready: z.object({ sum: z.number().nonnegative(), count }).optional() });
const usage = z.object({ calls: count, usd: z.number().nonnegative(), missing: count, unpriced: count });

function delta(after: number, before = 0) {
  if (after < before) throw new Error("Counter reset");
  return after - before;
}

export function counters(app: Database, baseline?: Database) {
  const read = (db: Database) => z.record(z.string(), usage).parse(state(db, "agent-usage:v1"));
  const current = read(app), previous = baseline ? read(baseline) : {};
  const cost = { calls: 0, estimatedUsd: 0, missing: 0, unpriced: 0 };
  for (const key of new Set([...Object.keys(previous), ...Object.keys(current)])) {
    const row = current[key], old = previous[key];
    if (!row) throw new Error("Missing model counter");
    cost.calls += delta(row.calls, old?.calls);
    cost.estimatedUsd += delta(row.usd, old?.usd);
    cost.missing += delta(row.missing, old?.missing);
    cost.unpriced += delta(row.unpriced, old?.unpriced);
  }
  const latency = z.object({ tv: histogram.optional(), movie: histogram.optional() }).parse(state(app, "acquisition-latency:v1"));
  return { latency, cost };
}

function stamp(path: string) {
  const file = lstatSync(path, { bigint: true });
  if (!file.isFile() || ["-wal", "-shm", "-journal"].some(s => existsSync(path + s)))
    throw new Error("Expected closed backups");
  return [file.dev, file.ino, file.size, file.ctimeNs, file.mtimeNs].join(":");
}

function snapshot(path: string) {
  const uri = pathToFileURL(path);
  uri.search = "?mode=ro&immutable=1";
  return new Database(uri.toString(), constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI);
}

// Capture times are supplied by the operator, not inferred from a copied file's mtime.
// Counter deltas describe completions; receipt cohorts describe newly created work.
export function measureWindow(first: string, last: string, start: string, end: string) {
  const iso = z.iso.datetime({ precision: 3 });
  if (iso.parse(start) >= iso.parse(end)) throw new Error("Invalid capture interval");
  const a = stamp(first), b = stamp(last);
  if (a === b) throw new Error("Expected two captures");
  using before = snapshot(first);
  using after = snapshot(last);
  const identity = (db: Database) => z.string().min(1).parse(state(db, "job-journal-namespace"));
  if (identity(before) !== identity(after)) throw new Error("Different installations");
  const initial = counters(before);
  const { cost, latency } = counters(after, before);
  const video = { movie: snapshotVideo(after, "movie"), tv: snapshotVideo(after, "tv") };
  function screen(media: "movie" | "tv") {
    const past = initial.latency[media]?.complete_to_ready, next = latency[media]?.complete_to_ready;
    const samples = delta(next?.count ?? 0, past?.count);
    const seconds = delta(next?.sum ?? 0, past?.sum);
    if (!samples && seconds) throw new Error("Inconsistent timing counters");
    const table = sql.raw<{id:number; created_at:string; finished_at:string|null}>(video[media].attempts).as("attempts");
    const cohort = typedGet(after, dbSql.selectFrom(table).leftJoin("acquisition_latency_receipts as r",
      join => join.onRef("r.acquisition_id", "=", "id").on("r.media", "=", media))
      .select(eb => [eb.fn.countAll<number>().as("created"), eb.fn.count<number>("r.acquisition_id").as("published"),
        sql<number>`count(*) filter (where finished_at is null)`.as("unfinished")])
      .where("created_at", ">=", start).where("created_at", "<", end));
    return { cohort, samples, meanCompleteToReadySeconds: samples ? seconds / samples : null };
  }
  function book(media: "audio" | "ebook") {
    // Both sides can be older than today's writable schema. Compare only
    // the columns recorded by the installation that produced the snapshot.
    const attempts = video.movie.shared
      ? sql<{media_type:string;status:string;snatched_at:string}>`(SELECT o.media_type,a.phase AS status,a.created_at AS snatched_at
        FROM book_offers o JOIN lifecycle_acquisitions a ON a.id='book:' || o.id)`
      : sql<{media_type:string;status:string;snatched_at:string}>`(SELECT media_type,status,snatched_at FROM releases)`;
    return typedGet(after, dbSql.selectFrom(attempts.as("attempts")).select([
      sql<number>`count(*)`.as("snatched"), sql<number>`count(*) filter (where status='imported')`.as("imported"),
      sql<number>`count(*) filter (where status='failed')`.as("failed"),
    ]).where("media_type", "=", media).where("snatched_at", ">=", start).where("snatched_at", "<", end));
  }
  const outcome = sql<string>`json_extract(value_json,'$.outcome.kind')`;
  const created = sql<string>`json_extract(value_json,'$.createdAt')`;
  const receipts = after.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_reuse_operations'").get()
    ? sql<{value_json:string}>`lifecycle_reuse_operations`
    : sql<{value_json:string}>`(SELECT value_json FROM app_state WHERE key GLOB 'cross-seed:operation:*')`;
  const reuse = typedGet(after, dbSql.selectFrom(receipts.as("receipts")).select([
    sql<number>`count(*)`.as("candidates"), sql<number>`count(${outcome})`.as("decided"),
    sql<number>`count(*) filter (where ${outcome}='seeding')`.as("seeding"),
  ]).where(created, ">=", start).where(created, "<", end))!;
  const report = { start, end, cost, movie: screen("movie"), tv: screen("tv"), audio: book("audio"), ebook: book("ebook"),
    reuse: { ...reuse, pending: reuse.candidates - reuse.decided, yield: reuse.decided ? reuse.seeding / reuse.decided : null } };
  if (a !== stamp(first) || b !== stamp(last)) throw new Error("Capture changed");
  return report;
}

if (import.meta.main) {
  try {
    if (Bun.argv.length !== 6) throw new Error("Arguments");
    console.log(JSON.stringify(measureWindow(Bun.argv[2]!, Bun.argv[3]!, Bun.argv[4]!, Bun.argv[5]!)));
  } catch {
    console.error("Expected two unchanged app backups from one installation, monotonic counters and UTC capture times (milliseconds).");
    process.exitCode = 1;
  }
}
