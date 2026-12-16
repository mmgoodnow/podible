import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { z } from "zod";
import { cancelledExecution, executionJoin, liveExecution } from "../execution-link";
import { bookTransferIntent } from "../../media/book-search";
import { PENDING_EDITION_SCORE } from "../../library/asset-selection";
import { AcquisitionParts } from "./parts";

const limit = 256;
const staged = z.object({
  version: z.literal(1), status: z.literal("staged"),
  candidateId: z.number().int(), bookId: z.number().int(), media: z.enum(["audio","ebook"]),
  parts: z.number().int().min(2).max(limit),
  selection: z.object({
    jobId: z.number().int().positive(),
    offers: z.array(z.string().regex(/^[a-f0-9]{64}$/)).max(limit),
  }).optional(),
});

type Part = {
  edition: number; book: number; media: string; position: number | null;
  writer: number; live: number | null; release: string; transfer: string | null;
  payload: string; directed: number; status: string;
};

const positive = z.number().int().positive();
const audio = z.object({
  bookId: positive, edition: z.enum(["narrated","dramatized"]), noMatch: z.never().optional(),
  candidate: z.object({ id: positive, count: positive, ready: z.never().optional(),
    parts: z.record(z.string(), z.object({ releaseId: positive, downloadJobId: positive, importJobId: positive.optional() })),
  }),
});
const repair = staged.pick({bookId:true, media:true, candidateId:true, parts:true, status:true})
  .extend({reviewJobId:positive, manualStamp:z.string(), reason:z.null()});

function parse(value: string | undefined): unknown {
  try { return value && JSON.parse(value); } catch { return undefined; }
}

function directedProof(db: Database, status: string) {
  const state = db.query<{value_json:string},[string]>("SELECT value_json FROM app_state WHERE key=?");
  const read = (key:string) => parse(state.get(key)?.value_json);
  const request = db.query(`SELECT 1 FROM jobs j JOIN lifecycle_acquisition_items a USING(acquisition_id)
    WHERE j.id=?1 AND j.type='acquire' AND j.book_id=?2 AND j.acquisition_id='discovery:' || j.id
      AND a.item_id='audio:' || ?2 AND j.payload_json ->> '$.bookId'=?2
      AND json_extract(j.payload_json,'$.media')='["audio"]' AND j.payload_json ->> '$.audioEdition'=?3
      AND json_type(j.payload_json,'$.repairReviewJobId') IS NULL`);
  const report = db.query(`SELECT 1 FROM jobs j JOIN book_offers b ON b.id=j.release_id
    WHERE j.id=?1 AND j.type='import' AND (j.book_id IS NULL OR j.book_id=?2)
      AND j.acquisition_id='book:' || b.id AND b.book_id=?2 AND b.media_type=?3
      AND json_type(j.payload_json,'$.userReportedIssue')='true'`);
  const children = db.query<{id:number; payload:string; live:number|null; status:string; exact:number},[number,string,number]>(`
    SELECT j.id,j.payload_json AS payload,${liveExecution(db)} AS live,${status} AS status,
      (j.type='import' AND j.dedupe_key='download:' || ?1 || ':import' AND j.id>?1 AND j.book_id=?3
        AND j.acquisition_id=?2 AND 'book:' || j.release_id=?2
        AND json_type(j.payload_json,'$.userReportedIssue') IS NULL) AS exact
    FROM jobs j ${executionJoin}
    WHERE j.dedupe_key='download:' || ?1 || ':import'
       OR (j.type='import' AND j.acquisition_id=?2) LIMIT 2`);
  const conflict = db.query(`SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?1
    UNION ALL SELECT 1 FROM lifecycle_choice_parts WHERE release_id=?2 AND role='delegate'
    UNION ALL SELECT 1 WHERE (SELECT count(*) FROM lifecycle_acquisition_transfers WHERE acquisition_id=?2)<>1`);
  const existing = db.query("SELECT 1 FROM lifecycle_choices WHERE id=?1 OR version_id=?1");
  const outputs = db.query<{writer:number|null; position:number; release:string},[number]>(`
    SELECT o.job_id AS writer,a.sequence_in_manifestation AS position,'book:' || a.source_release_id AS release
    FROM assets a LEFT JOIN book_import_outputs o ON o.asset_id=a.id WHERE a.manifestation_id=?`);

  return (parts:Part[]) => {
    const {book,edition,media} = parts[0]!;
    if (parts.length < 2 || existing.get("book:"+edition)) return;
    const first = bookTransferIntent.safeParse(parse(parts[0]!.payload)).data;
    if (!first) return;
    const { audioEditionRequestId:audioId, repairReviewJobId:reviewId } = first;
    if ((audioId === undefined) === (reviewId === undefined)) return;
    const repairKey = "book-quality-repair:" + edition;
    const target = audioId === undefined ? undefined : audio.safeParse(read("book-audio-edition-request:" + audioId)).data;
    if (audioId !== undefined) {
      if (!target || media !== "audio" || target.bookId !== book || target.candidate.id !== edition ||
          target.candidate.count !== parts.length || Object.keys(target.candidate.parts).length !== parts.length ||
          read("book-audio-edition:" + book + ":" + target.edition) !== audioId || state.get(repairKey) ||
          !request.get(audioId,book,target.edition)) return;
    } else {
      const intent = repair.safeParse(read(repairKey)).data;
      if (!intent || intent.bookId !== book || intent.media !== media || intent.candidateId !== edition ||
          intent.parts !== parts.length || intent.reviewJobId !== reviewId || !report.get(reviewId,book,media)) return;
    }
    const writers: Part[] = [];
    for (const [i,part] of parts.entries()) {
      const payload = bookTransferIntent.safeParse(parse(part.payload)).data;
      if (!payload || payload.audioEditionRequestId !== audioId || payload.repairReviewJobId !== reviewId ||
          payload.remainingChoices !== first.remainingChoices || part.writer <= (audioId ?? reviewId!) ||
          conflict.get(part.writer,part.release)) return;
      const imports = children.all(part.writer,part.release,book);
      const child = imports[0];
      if (target) {
        const slot = target.candidate.parts[i];
        if (!slot || slot.downloadJobId !== part.writer || "book:"+slot.releaseId !== part.release ||
            slot.importJobId !== child?.id) return;
      }
      // The legacy worker atomically handed publication to an import job.
      // The release alone cannot distinguish that job from a later review.
      if (child) {
        const input = bookTransferIntent.safeParse(parse(child.payload)).data;
        if (part.status !== "done" || imports.length !== 1 || !child.exact || child.live === null ||
            !input || input.infoHash !== payload.infoHash || input.manifestationId !== edition ||
            input.sequenceInManifestation !== i || input.audioEditionRequestId !== audioId ||
            input.repairReviewJobId !== reviewId || conflict.get(child.id,part.release)) return;
        writers.push({...part,writer:child.id,live:child.live,status:child.status});
      } else writers.push(part);
    }
    // A retry keeps the writer's job ID, even when its execution was archived.
    // Failure can precede or follow the output transaction; cancellation cannot authorize either.
    const resumable = (p:Part) => p.live || p.status === "failed";
    if (!writers.some(resumable)) return;
    const produced = new Set<number>();
    for (const row of outputs.iterate(edition)) {
      const writer = writers[row.position];
      if (!writer || writer.writer !== row.writer || writer.release !== row.release || produced.has(row.position)) return;
      produced.add(row.position);
    }
    if (writers.some((p,i) => !resumable(p) && (p.status !== "done" || !produced.has(i)))) return;
    return {writers,owner:audioId ?? null};
  };
}

// One pass at installation. Keep invalid siblings in the group: filtering one
// out could turn a damaged selection into a seemingly complete shorter one.
export function importParts(db: Database) {
  importGroups(db, "groups");
}

// Revision 26 already imported ordinary acquisitions. Never replay those
// mappings, or interpret later deletion of a slot as a request to repair it.
export function importDirectedParts(db: Database): string[] {
  return importGroups(db, "directed");
}

// One-time upgrade only. Reuse the existing writer proof, without inventing
// an ordered reservation or changing a version that already owns files.
export function stagePendingSingles(db: Database) {
  importGroups(db, "singles");
}

function importGroups(db: Database, mode:"groups"|"directed"|"singles") {
  if (!db.inTransaction) throw new Error("Ordered choice import requires a transaction");
  const choices = new AcquisitionParts(db, () => {});
  const created: string[] = [];
  const archived = db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'").get();
  const status = archived ? `coalesce(o.status,(SELECT CASE h.status WHEN 'succeeded' THEN 'done' ELSE h.status END
    FROM terminal_history h WHERE h.run_id=e.run_id AND h.job_id=j.id
      AND h.generation=j.execution_generation AND h.type=j.type))` : "o.status";
  const prove = directedProof(db,status);
  // A missing request ID on every writer must not downgrade a directed
  // candidate to an ordinary group. Count conflicting audio claims too.
  const audioClaims = new Map<number,number>();
  for (const {edition} of db.query<{edition:number},[]>(`
    SELECT CASE WHEN json_valid(value_json) THEN value_json ->> '$.candidate.id' END AS edition
    FROM app_state WHERE key GLOB 'book-audio-edition-request:*'`).iterate())
    if (Number.isSafeInteger(edition)) audioClaims.set(edition,(audioClaims.get(edition) ?? 0)+1);
  const repairClaim = db.query("SELECT 1 FROM app_state WHERE key='book-quality-repair:' || ?");
  const rows = db.query<Part,[]>(`
    SELECT m.id AS edition,m.book_id AS book,m.kind AS media,j.id AS writer,
      j.acquisition_id AS release,${liveExecution(db)} AS live,
      j.payload_json AS payload,(json_type(j.payload_json,'$.audioEditionRequestId') IS NOT NULL
        OR json_type(j.payload_json,'$.repairReviewJobId') IS NOT NULL) AS directed,
      ${status} AS status,
      CASE WHEN json_type(j.payload_json,'$.sequenceInManifestation')='integer'
        THEN j.payload_json ->> '$.sequenceInManifestation' END AS position,
      (SELECT t.id FROM book_offers b
        JOIN lifecycle_acquisition_releases r ON r.acquisition_id=j.acquisition_id AND r.release_id='book:' || b.id
        JOIN lifecycle_acquisition_items a ON a.acquisition_id=r.acquisition_id AND a.item_id=m.kind || ':' || m.book_id
        JOIN lifecycle_version_items v ON v.version_id=m.version_id AND v.item_id=a.item_id
        JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=r.acquisition_id
        JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.native_id=b.info_hash
        JOIN torrent_keys k ON k.transfer_id=t.id
        JOIN book_torrent_owners owner ON owner.torrent_id=k.id AND owner.book_id=m.book_id
        WHERE b.id=j.release_id AND j.acquisition_id='book:' || b.id AND j.book_id=m.book_id
          AND b.book_id=m.book_id AND b.media_type=m.kind AND b.info_hash=(j.payload_json ->> '$.infoHash')
          AND length(b.info_hash)=40 AND b.info_hash NOT GLOB '*[^0-9a-f]*'
          AND NOT EXISTS (SELECT 1 FROM jobs other WHERE other.acquisition_id=j.acquisition_id
            AND other.type='download' AND other.id<>j.id AND (other.id>j.id OR NOT EXISTS (
              SELECT 1 FROM jobs j ${executionJoin} WHERE j.id=other.id AND ${cancelledExecution(db)})))) AS transfer
    FROM jobs j ${executionJoin}
    JOIN manifestation_keys m ON m.id=CASE WHEN json_valid(j.payload_json)
      THEN CASE WHEN json_type(j.payload_json,'$.manifestationId')='integer'
        THEN j.payload_json ->> '$.manifestationId' END END
    WHERE j.type='download'
      AND NOT (${cancelledExecution(db)} AND EXISTS (SELECT 1 FROM jobs later
        WHERE later.acquisition_id=j.acquisition_id AND later.type='download' AND later.id>j.id))
    ORDER BY m.id,position,j.id`);
  const state = db.query<{value_json:string},[number]>(
    "SELECT value_json FROM app_state WHERE key='book-quality-upgrade:' || ?");
  const parent = db.query(`SELECT 1 FROM jobs j JOIN lifecycle_acquisition_items a USING(acquisition_id)
    WHERE j.id=? AND j.type='acquire' AND j.acquisition_id='discovery:' || j.id AND j.book_id=? AND a.item_id=?`);

  function importGroup(parts: Part[]) {
    const first = parts[0];
    if (!first || parts.length > limit || parts.some((p,i) => p.position !== i || !p.transfer || p.live === null) ||
        new Set(parts.map(p => p.transfer)).size !== parts.length) return;
    const { edition, book, media } = first;
    const id = "book:" + edition;
    const raw = state.get(edition);
    let selection: z.infer<typeof staged>["selection"];
    let owner: number | null = null;
    const claims = (audioClaims.get(edition) ?? 0) + (repairClaim.get(edition) ? 1 : 0);
    if (mode === "singles") {
      if (raw || claims || parts.length !== 1 || first.status === "done" || first.directed) return;
      // Before holds recorded release IDs, require both independent authority
      // and a unique matching release. Never infer authority from a title.
      const manual = !!db.query(`SELECT 1 FROM lifecycle_acquisitions a
        JOIN book_offers b ON a.id='book:' || b.id
        JOIN app_state s ON s.key='book-quality-manual:' || b.book_id || ':' || b.media_type
        WHERE a.id=? AND a.authority IN ('independent','both') AND CASE WHEN json_valid(s.value_json)
          THEN json_type(s.value_json,'$.releaseId') IS NULL AND s.value_json ->> '$.releaseTitle'=b.title END
          AND NOT EXISTS (SELECT 1 FROM book_offers other WHERE other.book_id=b.book_id
            AND other.media_type=b.media_type AND other.title=b.title AND other.id<>b.id)`).get(first.release);
      const staged = db.run(`UPDATE manifestation_keys AS m SET preferred_score=? WHERE m.id=? AND preferred_score=0
        AND NOT EXISTS (SELECT 1 FROM assets WHERE manifestation_id=m.id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=m.version_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=m.version_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?)
        AND EXISTS (SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND authority<>'unknown')`,
        [PENDING_EDITION_SCORE,edition,first.writer,first.release]);
      if (staged.changes) db.run("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)",
        ["book-quality-upgrade:"+edition,JSON.stringify({version:1,bookId:book,media,candidateId:edition,
          parts:1,manual:manual || undefined,baseline:null,preflight:null,assessment:null,status:"staged",reason:null}),new Date().toISOString()]);
      return;
    }
    if (claims || parts.some(p => p.directed)) {
      if (raw || claims !== 1) return;
      const proven = prove(parts);
      if (!proven) return;
      parts = proven.writers;
      owner = proven.owner;
    } else if (mode === "directed") return;
    else if (raw) {
      const intent = staged.safeParse(parse(raw.value_json)).data;
      if (!intent || intent.candidateId !== edition || intent.bookId !== book || intent.media !== media ||
          parts.length > intent.parts) return;
      selection = intent.selection;
      if (selection) {
        const { offers, jobId } = selection;
        if (offers.length !== intent.parts || new Set(offers).size !== intent.parts ||
            parts.some(p => p.writer <= jobId) || !parent.get(jobId,book,media + ":" + book)) return;
      } else if (parts.length !== intent.parts) return;
    } else if (parts.length < 2 || !parts.some(p => p.live)) return;

    // A direct handoff proves sibling jobs, not the offer keys of a future search.
    const offers = selection?.offers ?? parts.map(p =>
      "legacy:" + createHash("sha256").update(id + ":" + p.writer).digest("hex"));
    choices.start({ id, version:id, owner:selection?.jobId ?? owner, offers });
    parts.forEach(({writer,release,transfer},position) =>
      choices.bind({id,position,offer:offers[position]!,writer,release,transfer:transfer!}));
    if (mode === "directed") created.push(id);
  }

  let group: Part[] = [];
  for (const row of rows.iterate()) {
    if (group.length && group[0]!.edition !== row.edition) {
      importGroup(group);
      group = [];
    }
    if (group.length <= limit) group.push(row);
  }
  importGroup(group);
  return created;
}
