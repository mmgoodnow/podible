import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { publicationFactsSchema } from "@podible/lifecycle/schema";
import { projectObservations } from "@podible/lifecycle/publication-facts";
import { revision } from "../../src/db/lifecycle/installation";

test.each(["legacy","revision 8","revision 44","revision 61","current"])("the read-only Plex timing report requires a completed download and its exact publication (%s)", layout => {
  const hasOrigins = layout === "revision 61" || layout === "current";
  const dir = mkdtempSync(path.join(tmpdir(), "plex-latency-report-"));
  const filename = path.join(dir, "podible.sqlite");
  const execution = path.join(dir, "execution.sqlite");
  const stamp = (seconds: number) => new Date(Date.UTC(2026, 0, 1) + seconds * 1000).toISOString();
  try {
    {
      using db = new Database(filename);
      db.exec(`CREATE TABLE acquisition_latency_receipts(media, acquisition_id);
        CREATE TABLE media_torrents(id, client_id, native_id, observation_json);
        CREATE TABLE job_executions(job_id, run_id);
        CREATE TABLE app_state(key, value_json);`);
      db.run("INSERT INTO job_executions VALUES (2, 'tv-run')");
      for (const media of ["movie", "tv"]) db.exec(`
        CREATE TABLE ${media}_acquisitions(id, target_id, job_id, reason, created_at);
        CREATE TABLE ${media}_versions(id, acquisition_id, facts_json, created_at);
        CREATE TABLE ${media}_events(id, target_id, acquisition_id, event_key, stage, created_at);
        CREATE TABLE ${media}_acquisition_downloads(acquisition_id, torrent_id);`);
      const fixture = (media: "movie" | "tv", id: number, completion: number, publication: number, receipt = true) => {
        const base = id * 10;
        const version = 100 + id;
        db.run(`INSERT INTO ${media}_acquisitions VALUES (?,1,?,'initial',?)`, [id, media === "tv" ? id : null, stamp(2)]);
        db.run("INSERT INTO media_torrents VALUES (?,'client',?,?)",
          [id, String(id), JSON.stringify({ complete: true, completedAt: stamp(completion) })]);
        db.run(`INSERT INTO ${media}_versions VALUES (?,?,?,?)`, [version, id, JSON.stringify({
          attemptKey: "tv:attempt:0", source: { ref: { clientId: "client", nativeId: String(id) } },
        }), stamp(7)]);
        db.run("INSERT INTO app_state VALUES (?,?)", ["release-health:movie-version-source:" + version, JSON.stringify({ id })]);
        db.run(`INSERT INTO ${media}_acquisition_downloads VALUES (?,?)`, [id, id]);
        if (receipt) db.run("INSERT INTO acquisition_latency_receipts VALUES (?,?)", [media, id]);
        const event = (order: number, key: string, stage: string, at: number) =>
          db.run(`INSERT INTO ${media}_events VALUES (?,1,?,?,?,?)`, [base + order, id, key, stage, stamp(at)]);
        event(1, `tv-acquisition:${id}:0:publishing`, "publishing", 8);
        if (media === "tv" || id === 4) event(2, `tv-acquisition:${id}:1:publishing`, "publishing", 11);
        event(3, `${media === "tv" ? "tv-" : ""}published:1:${version}`, "available", publication);
      };
      fixture("movie", 1, 4, 18);
      fixture("tv", 2, 4, 34);
      fixture("movie", 3, 1, 19); // Reused bytes.
      fixture("movie", 4, 4, 20); // Publishing attempt is ambiguous.
      fixture("tv", 5, 4, 21, false); // No recorded acquisition sample.
      if (hasOrigins) fixture("movie", 6, 4, 22); // Transfer without a registration.
      if (layout === "current") {
        fixture("movie", 7, 4, 23); // Ready event belongs to a different acquisition.
        fixture("movie", 8, 4, 24); // One contributor lost registration.
        fixture("movie", 9, 4, 25); // One contributor has no observed completion.
      }
      if (layout !== "legacy") {
        const origins = hasOrigins ? "lifecycle_version_origins" : "lifecycle_version_transfers";
        db.exec(`CREATE TABLE lifecycle_installation(revision INTEGER);
          INSERT INTO lifecycle_installation VALUES(${layout === "current" ? revision : Number(layout.split(" ")[1])});
          CREATE TABLE lifecycle_requests(id TEXT);
          CREATE TABLE lifecycle_versions(id TEXT, acquisition_id TEXT, created_at);
          CREATE TABLE lifecycle_acquisitions(id TEXT PRIMARY KEY, reason, created_at, finished_at, decision_json TEXT);
          CREATE TABLE lifecycle_acquisition_transfers(acquisition_id TEXT, transfer_id TEXT);
          CREATE TABLE jobs(id, acquisition_id TEXT);
          ${hasOrigins
            ? "CREATE TABLE lifecycle_transfers AS SELECT 'torrent:'||id AS id,nullif(id,6) AS registration_id,observation_json FROM media_torrents"
            : "CREATE TABLE torrent_keys AS SELECT id,'torrent:'||id AS transfer_id,observation_json FROM media_torrents"};
          DROP TABLE media_torrents;
          CREATE TABLE ${origins}(version_id,acquisition_id,transfer_id${hasOrigins ? ",release_id,part" : ""});
          CREATE TABLE lifecycle_origin_holds(version_id);
          DROP TABLE app_state;
          UPDATE tv_versions SET facts_json=json_remove(facts_json,'$.source');`);
        for (const media of ["movie","tv"]) {
          db.exec(`INSERT INTO lifecycle_versions
              SELECT '${media}:'||id,'${media}:'||acquisition_id,created_at FROM ${media}_versions;
            INSERT INTO ${origins}
              SELECT '${media}:'||id,'${media}:'||acquisition_id,'torrent:'||acquisition_id
                ${hasOrigins ? ",'offer:'||acquisition_id,0" : ""} FROM ${media}_versions;
            CREATE TABLE ${media}_version_keys AS SELECT id,facts_json,'${media}:'||id AS version_id FROM ${media}_versions;
            DROP TABLE ${media}_versions;
            CREATE TABLE ${media}_attempt_keys AS SELECT id,target_id,NULL AS request_id FROM ${media}_acquisitions;
            INSERT INTO lifecycle_acquisitions SELECT '${media}:'||id,reason,created_at,NULL,NULL FROM ${media}_acquisitions;
            INSERT INTO jobs SELECT job_id,'${media}:'||id FROM ${media}_acquisitions WHERE job_id IS NOT NULL;
            INSERT INTO lifecycle_acquisition_transfers
              SELECT '${media}:'||acquisition_id,'torrent:'||torrent_id FROM ${media}_acquisition_downloads;`);
          for (const suffix of ["acquisitions","acquisition_downloads"]) {
            const name = media + "_" + suffix;
            if (layout === "revision 8")
              db.exec(`ALTER TABLE ${name} RENAME TO original_${name}; CREATE VIEW ${name} AS SELECT * FROM original_${name}`);
            else db.exec(`DROP TABLE ${name}`);
          }
        }
      }
      if (layout === "current") {
        db.exec(publicationFactsSchema);
        db.exec(`DROP TABLE jobs; DROP TABLE job_executions;
          UPDATE movie_events SET event_key='movie:'||acquisition_id||':publishing'
            WHERE stage='publishing' AND acquisition_id<>4;
          UPDATE movie_events SET acquisition_id=1 WHERE stage='available' AND acquisition_id=7;
          UPDATE tv_events SET event_key='tv:2:publishing' WHERE id=21;
          UPDATE tv_version_keys SET facts_json='{}';
          INSERT INTO lifecycle_transfers VALUES ('torrent:10',10,NULL), ('torrent:11',NULL,NULL), ('torrent:12',12,NULL);
          INSERT INTO lifecycle_acquisition_transfers VALUES ('tv:2','torrent:10'),('movie:8','torrent:11'),('movie:9','torrent:12');
          INSERT INTO lifecycle_version_origins VALUES ('tv:102','tv:2','torrent:10','offer:10',1),
            ('movie:108','movie:8','torrent:11','offer:11',1), ('movie:109','movie:9','torrent:12','offer:12',1);`);
        // Use the worker's sealed observations. The mutable snapshot for TV
        // says 4 seconds, while the final contributor completed at 6 seconds.
        for (const id of [1,2,3,4,7,8,9,10]) {
          const owner = id===2 || id===10 ? "tv:2" : "movie:"+id;
          projectObservations(db, owner, id, [{ kind:"record-transfer", transfer: {
            id:"torrent:"+id, release:"offer:"+id, authority:"managed", state:"seeding",
            placement:{ client:"client", target:owner, device:"device", root:"root" },
            protection:"isolated-writes", bindings:[], members:[{index:0,complete:true}],
            obligation:"unknown", seededSeconds:0, completedAt:stamp(id===10 ? 6 : id===3 ? 1 : 4),
          }}]);
        }
      }
    }
    {
      using db = new Database(execution);
      db.exec("CREATE TABLE workflow_steps(run_id, name, kind, status, started_at, updated_at, created_at, output)");
      const phase = (name: string, from: number, to: number) => ({ name, startedAt: Date.parse(stamp(from)), finishedAt: Date.parse(stamp(to)) });
      for (const [step, kind, start, end] of [
        ["completion:0:inspect", "step", 3, 5],
        ["seal-download", "step", 4, 5],
        ["inspect", "step", 5, 8],
        ["plex-publication:0", "step", 8, 14],
        ["plex-publication:0:event:0", "wait", 14, 24],
        ["plex-publication:1", "step", 24, 35],
        ["sensitive-step-name", "step", 34, 36],
      ] as const) {
        const output = step === "plex-publication:1" ? JSON.stringify({ phases: [
          phase("publication:scan", 23, 25), phase("publication:verify", 25, 35),
          phase("sensitive-phase-name", 25, 29), phase("publication:promote", 29, 28),
        ] }) : step === "seal-download" ? JSON.stringify({ phases: [phase("canonical-seal:daemon", 4, 5)] }) : null;
        db.run("INSERT INTO workflow_steps VALUES ('tv-run',?,?,'completed',?,?,?,?)",
          ["tv:attempt:0:" + step, kind, Date.parse(stamp(start)), Date.parse(stamp(end)), Date.parse(stamp(start)), output]);
      }
    }
    const result = Bun.spawnSync([process.execPath, "run", path.resolve(import.meta.dir, "../../scripts/report-plex-latency.ts"),
      "--db", filename, "--execution-db", execution, "--since", stamp(18), "--limit", layout === "current" ? "10" : "1"]);
    expect(result.stderr.toString()).toBe("");
    expect(result.exitCode).toBe(0);
    const { report } = JSON.parse(result.stdout.toString());
    if (layout === "current") {
      expect(report[0].samples).toMatchObject([{ acquisitionId:1, versionId:101, totalMs:14000, timeline:null }]);
      expect(report[1].samples).toMatchObject([{ acquisitionId:2, versionId:102, completeAt:stamp(6),
        preparationMs:2000, publicationMs:26000, totalMs:28000, timeline:null }]);
      expect(report.map((row:{samples:unknown[]})=>row.samples.length)).toEqual([1,1]);
      return;
    }
    expect(report).toMatchObject([
      { media: "movie", targetMs: 12000, candidatesExamined: 3, samples: [{ acquisitionId: 1, versionId: 101, preparationMs: 4000, publicationMs: 10000, totalMs: 14000, underTarget: false }] },
      { media: "tv", candidatesExamined: 1, samples: [{ acquisitionId: 2, versionId: 102, preparationMs: 4000, publicationMs: 26000, totalMs: 30000,
        underTarget: false, timeline: { truncated: false, segments: [
          { phase: "read_torrent_completion", fromMs: 0, toMs: 1000 },
          { phase: "seal_files", fromMs: 0, toMs: 1000, subphases: [
            { phase: "canonical-seal:daemon", fromMs: 0, toMs: 1000 },
          ] },
          { phase: "review_import", fromMs: 1000, toMs: 4000 },
          { phase: "publication_attempt", fromMs: 4000, toMs: 10000 },
          { phase: "wait_for_plex_event", fromMs: 10000, toMs: 20000 },
          { phase: "publication_attempt", fromMs: 20000, toMs: 30000, subphases: [
            { phase: "publication:scan", fromMs: 20000, toMs: 21000 },
            { phase: "publication:verify", fromMs: 21000, toMs: 30000 },
          ] },
        ] } }] },
    ]);
    expect(report[1].samples[0].timeline.segments[3].subphases).toBeUndefined();
    expect(result.stdout.toString()).not.toContain("sensitive-");
    expect(report[1].samples[0].timeline.segments.at(-1).subphases).toHaveLength(2);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
