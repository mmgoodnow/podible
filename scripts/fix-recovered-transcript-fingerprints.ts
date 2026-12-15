/**
 * One-shot: recompute the manifestation transcript fingerprint to match what
 * processChapterAnalysisJob will compute from the live audio files, so the
 * recovered transcripts hit the cache instead of triggering re-transcription.
 */
import type { Database } from "bun:sqlite";
import path from "node:path";
import { fingerprintReader, installTranscript, isRecoveryFile, runRepair } from "./transcript-storage";

export async function fixRecoveredFingerprints(db: Database, transcriptsDir: string) {
  const fingerprint = fingerprintReader(db);
  const rows = db.query<{ manifestation_id: number; fingerprint: string; transcript_path: string }, []>(`
    SELECT manifestation_id, fingerprint, transcript_path FROM manifestation_transcripts
    WHERE status = 'succeeded' AND transcript_path IS NOT NULL
  `).all();

  for (const row of rows) {
    const id = row.manifestation_id;
    const name = path.basename(row.transcript_path);
    if (path.dirname(row.transcript_path) !== transcriptsDir || !isRecoveryFile(name, id)) continue;
    const correctFp = await fingerprint(id);
    if (!correctFp || correctFp === row.fingerprint) continue;

    const newPath = path.join(transcriptsDir, `m${id}-${correctFp}.json`);
    await installTranscript(db, row.transcript_path, newPath, () => {
      db.query("UPDATE manifestation_transcripts SET fingerprint = ?, transcript_path = ? WHERE manifestation_id = ?")
        .run(correctFp, newPath, id);
      db.query("UPDATE chapter_analysis SET fingerprint = ? WHERE manifestation_id = ?").run(correctFp, id);
    });
    console.log(`m${id}: ${row.fingerprint.slice(0, 12)} -> ${correctFp.slice(0, 12)}`);
  }
}

if (import.meta.main) await runRepair(fixRecoveredFingerprints);
