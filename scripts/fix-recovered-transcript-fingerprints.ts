/**
 * One-shot: recompute the manifestation transcript fingerprint to match what
 * processChapterAnalysisJob will compute from the live audio files, so the
 * recovered transcripts hit the cache instead of triggering re-transcription.
 */
import { dbSql, typedAll, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import path from "node:path";
import { fingerprintReader, installTranscript, isRecoveryFile, runRepair } from "./transcript-storage";

export async function fixRecoveredFingerprints(db: Database, transcriptsDir: string) {
  const fingerprint = fingerprintReader(db);
  const rows = typedAll(db, dbSql.selectFrom("manifestation_transcripts")
    .select(["manifestation_id", "fingerprint", "transcript_path"])
    .where("status", "=", "succeeded").where("transcript_path", "is not", null)
    .$narrowType<{ transcript_path: string }>());

  for (const row of rows) {
    const id = row.manifestation_id;
    const name = path.basename(row.transcript_path);
    if (path.dirname(row.transcript_path) !== transcriptsDir || !isRecoveryFile(name, id)) continue;
    const correctFp = await fingerprint(id);
    if (!correctFp || correctFp === row.fingerprint) continue;

    const newPath = path.join(transcriptsDir, `m${id}-${correctFp}.json`);
    await installTranscript(db, row.transcript_path, newPath, () => {
      typedRun(db, dbSql.updateTable("manifestation_transcripts")
        .set({ fingerprint: correctFp, transcript_path: newPath }).where("manifestation_id", "=", id));
      typedRun(db, dbSql.updateTable("chapter_analysis").set({ fingerprint: correctFp }).where("manifestation_id", "=", id));
    });
    console.log(`m${id}: ${row.fingerprint.slice(0, 12)} -> ${correctFp.slice(0, 12)}`);
  }
}

if (import.meta.main) await runRepair(fixRecoveredFingerprints);
