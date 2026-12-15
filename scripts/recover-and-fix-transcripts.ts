/**
 * One-shot: for manifestations whose combined transcript file exists on disk
 * (m<ID>-*.json) but whose manifestation_transcripts row is missing/failed/pending,
 * recompute the correct live fingerprint, rename the file to match, and upsert a
 * succeeded row. Lets recovered transcripts hit the cache instead of re-transcribing.
 */
import type { Database } from "bun:sqlite";
import path from "node:path";
import { readdir } from "node:fs/promises";
import { fingerprintReader, installTranscript, isRecoveryFile, runRepair } from "./transcript-storage";

export async function recoverAndFixTranscripts(db: Database, transcriptsDir: string) {
  const fingerprint = fingerprintReader(db);
  const targets = db.query<{ manifestation_id: number; algorithm_version: string }, []>(`
    SELECT ca.manifestation_id, ca.algorithm_version
    FROM chapter_analysis ca
    LEFT JOIN manifestation_transcripts mt ON mt.manifestation_id = ca.manifestation_id
    WHERE ca.chapters_json IS NULL AND (mt.status IS NULL OR mt.status <> 'succeeded')
  `).all();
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
      db.query(`
        INSERT INTO manifestation_transcripts
          (manifestation_id, status, source, algorithm_version, fingerprint, transcript_path, error, updated_at)
        VALUES (?, 'succeeded', 'whisper_transcript', ?, ?, ?, NULL, ?)
        ON CONFLICT(manifestation_id) DO UPDATE SET
          status = 'succeeded', source = 'whisper_transcript', algorithm_version = excluded.algorithm_version,
          fingerprint = excluded.fingerprint, transcript_path = excluded.transcript_path, error = NULL, updated_at = excluded.updated_at
      `).run(id, algorithm_version, correctFp, newPath, new Date().toISOString());
      db.query("UPDATE chapter_analysis SET fingerprint = ? WHERE manifestation_id = ?").run(correctFp, id);
    });
    console.log(`m${id}: recovered -> fp ${correctFp.slice(0, 12)}`);
  }
}

if (import.meta.main) await runRepair(recoverAndFixTranscripts);
