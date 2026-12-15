import { upgradeInstallation } from "../src/db/lifecycle/upgrade";
import { videoHistory } from "../src/db/lifecycle/video-attempts";
import { videoVersionHistory, videoVersionKeys } from "../src/db/lifecycle/video-versions";
import { videoTransfers } from "../src/db/lifecycle/transfer-links";
import { Database, constants } from "bun:sqlite";
import { copyFileSync, existsSync, lstatSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { recoverVersionSource, tvSourceSchema, tvVersionProofKey } from "../src/tv/source-reuse";
import { SettingsStore } from "../src/db/settings-store";
import { TvRepo } from "../src/tv/repo";
import { CrossSeedRepo } from "../src/media/cross-seed-state";
import { ownsEvidence } from "./offline-journal";

function immutable(file: string) {
  const uri = pathToFileURL(file);
  uri.search = "?immutable=1&mode=ro";
  return new Database(uri.toString(), constants.SQLITE_OPEN_URI | constants.SQLITE_OPEN_READONLY);
}

export function rehearseSources(domain: string, execution: string) {
  for (const file of [domain, execution]) {
    if (!lstatSync(file).isFile() || ["-shm","-wal","-journal"].some(s => existsSync(file + s)))
      throw new Error("Expected closed backups");
  }
  const root = mkdtempSync(join(tmpdir(), "source-rehearsal-"));
  try {
    const path = join(root, "application.sqlite");
    copyFileSync(domain, path);
    return convertTvEvidence(path, execution);
  } finally { rmSync(root, { recursive: true, force: true }); }
}

// Call only on a disposable application copy, before changing any execution IDs.
export function convertTvEvidence(path: string, execution: string) {
  const versions: string[] = [];
  const downloads: { targetId: number; torrentId: number; hash: string }[] = [];
  let missing = 0, incomplete = 0;
  {
    using db = new Database(path);
    upgradeInstallation(db);
    using history = immutable(execution);
    const repo = new SettingsStore(db);
    const tv = new TvRepo(db, () => {}, () => { throw new Error("Offline job lookup"); });
    const seeds = new CrossSeedRepo(db);
    const run = history.query<{ input: string; workflow: string }, [string]>(
      "SELECT input,workflow FROM workflow_runs WHERE id=?");
    const steps = history.query<{ name: string; output: string }, [string]>(`
      SELECT name,output FROM workflow_steps WHERE run_id=? AND status='completed'
      AND (name LIKE 'tv:%:source-evidence' OR name LIKE 'tv:attempt:%:version' OR name LIKE 'tv:attempt:%:snatch'
        OR name LIKE 'tv:attempt:%:download-intent' OR name LIKE 'tv:attempt:%:metainfo:request:%')`);
    const jobs = db.query<{ job: number; acquisition: number; target: number; generation: number;
      runId: string; version: number | null }, []>(`
      SELECT a.job_id job,a.id acquisition,a.target_id target,j.execution_generation generation,e.run_id runId,v.id version
      FROM ${videoHistory(db,"tv").attempts} a LEFT JOIN jobs j ON j.id=a.job_id LEFT JOIN job_executions e ON e.job_id=j.id
      LEFT JOIN ${videoVersionHistory(db,"tv")} h ON h.acquisition_id=a.id
      LEFT JOIN ${videoVersionKeys(db,"tv")} v ON v.id=h.version_id
      WHERE json_type(v.facts_json,'$.source') IS NOT 'object' AND (v.id IS NOT NULL OR
        EXISTS (SELECT 1 FROM ${videoTransfers(db,"tv")} d WHERE d.acquisition_id=a.id))`).all();
    db.transaction(() => {
      for (const row of jobs) {
        const owner = run.get(row.runId);
        if (!owner || !ownsEvidence({ ...owner, input: JSON.parse(owner.input) }, row.job, row.generation, "tv"))
          throw new Error("Wrong owner");
        const receipts = steps.all(row.runId).map(r => ({ name: r.name, output: JSON.parse(r.output) }));
        if (row.version !== null) {
          const version = tv.versionSources(row.target).find(v => v.version.id === row.version)!;
          const proof = recoverVersionSource(version.version, version.downloads, receipts);
          if (!proof) { incomplete++; continue; }
          const key = tvVersionProofKey(row.version, row.job, row.generation);
          repo.setJsonState(key, proof.source);
          versions.push(key);
        } else {
          const evidence = receipts.filter(r => r.name.endsWith(":source-evidence"));
          if (!evidence.length) missing++;
          for (const step of evidence) {
            const source = tvSourceSchema.parse(step.output);
            seeds.saveTvProof(row.acquisition, row.job, step.name.slice(0, -":source-evidence".length), source);
            const torrent = tv.downloads(row.target).find(d => d.native_id === source.ref.nativeId &&
              d.client_id === source.ref.clientId)!;
            downloads.push({ targetId: row.target, torrentId: torrent.id, hash: source.ref.nativeId });
          }
        }
      }
    })();
  }
  using reopened = new Database(path, { readonly: true });
  const restored = new SettingsStore(reopened);
  for (const key of versions) tvSourceSchema.parse(restored.getJsonState(key));
  for (const { targetId, torrentId, hash } of downloads) {
    const rows = [...new CrossSeedRepo(reopened).sourceProofs({ media: "tv", targetId }, torrentId)];
    if (!rows.some(r => r.source_json && tvSourceSchema.parse(JSON.parse(r.source_json)).ref.nativeId === hash))
      throw new Error("Missing source after reopen");
  }
  return { versions: versions.length, evidence: downloads.length, incomplete, withoutReceipts: missing };
}

if (import.meta.main) {
  try {
    const result = rehearseSources(Bun.argv[2]!, Bun.argv[3]!);
    console.log(JSON.stringify(result));
    if (result.incomplete) process.exitCode = 1;
  } catch { console.error("TV source rehearsal blocked: verify ownership, receipts and manifest bindings"); process.exitCode = 1; }
}
