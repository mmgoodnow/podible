import { dbSql, typedGet, typedAll } from "@podible/database";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { ChapterAnalysisRow, ManifestationTranscriptRow } from "../app-types";
import { readBookEditions } from "../db/lifecycle/book-editions";
import { immediateTransaction } from "../db-transaction";

const status = z.enum(["pending", "succeeded", "failed"]);
const id = z.number().int().positive();
type Evidence = {
  manifestationId: number;
  status: z.infer<typeof status>;
  source: string;
  algorithmVersion: string;
  fingerprint: string;
  error?: string | null;
};

function fields(input: Evidence) {
  return {
    status: status.parse(input.status),
    source: input.source,
    algorithm_version: input.algorithmVersion,
    fingerprint: input.fingerprint,
    error: input.error ?? null,
    updated_at: new Date().toISOString(),
  };
}

function checked<T extends { status: string }>(row: T) {
  return { ...row, status: status.parse(row.status) };
}

/** Transcription and curation have separate outcomes for the same audio edition. */
export class ChapterStore {
  constructor(private db: Database, private guard: () => void) {}

  analysis(manifestationId: number): ChapterAnalysisRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("chapter_analysis").selectAll()
      .where("manifestation_id", "=", id.parse(manifestationId)));
    return row && checked(row);
  }

  transcript(manifestationId: number): ManifestationTranscriptRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("manifestation_transcripts").selectAll()
      .where("manifestation_id", "=", id.parse(manifestationId)));
    return row && checked(row);
  }

  booksNeedingCuration(): number[] {
    const candidates = typedAll(this.db, dbSql.selectFrom("chapter_analysis as a").innerJoin("manifestation_keys as m", "m.id", "a.manifestation_id")
      .distinct().select("m.book_id").where("a.status", "=", "succeeded").where("a.chapters_json", "is", null)
      .where("m.kind", "=", "audio").where(eb => eb.exists(eb.selectFrom("assets").select("id")
        .whereRef("book_id", "=", "m.book_id").where("mime", "=", "application/epub+zip"))));
    return candidates.map(row => row.book_id).filter(id => {
      const { audio, ebookAsset } = readBookEditions(this.db, id);
      if (!audio || ebookAsset?.mime !== "application/epub+zip") return false;
      const analysis = this.analysis(audio.manifestation.id);
      return analysis?.status === "succeeded" && analysis.chapters_json === null;
    });
  }

  saveTranscript(input: Evidence & { transcriptPath?: string | null }): ManifestationTranscriptRow {
    const values = { ...fields(input), transcript_path: input.transcriptPath ?? null };
    return immediateTransaction(this.db, this.guard, () => {
      const row = typedGet(this.db, dbSql.insertInto("manifestation_transcripts")
        .values({ ...values, manifestation_id: id.parse(input.manifestationId) })
        .onConflict(oc => oc.column("manifestation_id").doUpdateSet(values)).returningAll());
      if (!row) throw new Error("Transcript write did not return an edition");
      return checked(row);
    });
  }

  saveAnalysis(input: Evidence & {
    chaptersJson?: string | null;
    debugJson?: string | null;
    resolvedBoundaryCount?: number;
    totalBoundaryCount?: number;
  }): ChapterAnalysisRow {
    const values = {
      ...fields(input),
      chapters_json: input.chaptersJson ?? null,
      debug_json: input.debugJson ?? null,
      resolved_boundary_count: input.resolvedBoundaryCount ?? 0,
      total_boundary_count: input.totalBoundaryCount ?? 0,
    };
    return immediateTransaction(this.db, this.guard, () => {
      const row = typedGet(this.db, dbSql.insertInto("chapter_analysis")
        .values({ ...values, manifestation_id: id.parse(input.manifestationId) })
        .onConflict(oc => oc.column("manifestation_id").doUpdateSet(values)).returningAll());
      if (!row) throw new Error("Chapter write did not return an edition");
      return checked(row);
    });
  }
}
