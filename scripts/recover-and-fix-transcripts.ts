/**
 * One-shot: for manifestations whose combined transcript file exists on disk
 * (m<ID>-*.json) but whose manifestation_transcripts row is missing/failed/pending,
 * recompute the correct live fingerprint, rename the file to match, and upsert a
 * succeeded row. Lets recovered transcripts hit the cache instead of re-transcribing.
 */
import { dbSql, typedAll, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import path from "node:path";
import { readdir } from "node:fs/promises";
import { fingerprintReader, installTranscript, isRecoveryFile, runRepair } from "./transcript-storage";

export async function recoverAndFixTranscripts(db: Database, transcriptsDir: string) {
  const fingerprint = fingerprintReader(db);
  const targets = typedAll(db, dbSql.selectFrom("chapter_analysis as ca")
    .leftJoin("manifestation_transcripts as mt", "mt.manifestation_id", "ca.manifestation_id")
    .select(["ca.manifestation_id", "ca.algorithm_version"])
    .where("ca.chapters_json", "is", null)
    .where(eb => eb.or([eb("mt.status", "is", null), eb("mt.status", "!=", "succeeded")])));
  const entries = await readdir(transcriptsDir);

  for (const { manifestation_id: id, algorithm_version } of targets) {
    const matches = entries.filter(name => isRecoveryFile(name, id));
    if (matches.length !== 1) {
      console.log(`m${id}: found ${matches.length} combined transcripts, skipping`);
      continue;
    }
    const correctFp = await fingerprint(id);
    if (!correctFp) continue;

    const oldPath = path.join(transcriptsDir, matches[0]!);
    const newPath = path.join(transcriptsDir, `m${id}-${correctFp}.json`);
    await installTranscript(db, oldPath, newPath, () => {
      const values = {
        status: "succeeded", source: "whisper_transcript", algorithm_version,
        fingerprint: correctFp, transcript_path: newPath, error: null, updated_at: new Date().toISOString(),
      };
      typedRun(db, dbSql.insertInto("manifestation_transcripts").values({ manifestation_id: id, ...values })
        .onConflict(conflict => conflict.column("manifestation_id").doUpdateSet(values)));
      typedRun(db, dbSql.updateTable("chapter_analysis").set({ fingerprint: correctFp }).where("manifestation_id", "=", id));
    });
    console.log(`m${id}: recovered -> fp ${correctFp.slice(0, 12)}`);
  }
}

if (import.meta.main) await runRepair(recoverAndFixTranscripts);
