import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { z } from "zod";
import { cancelledExecution, executionJoin, liveExecution } from "../execution-link";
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
};

// One pass at installation. Keep invalid siblings in the group: filtering one
// out could turn a damaged selection into a seemingly complete shorter one.
export function importParts(db: Database) {
  if (!db.inTransaction) throw new Error("Ordered choice import requires a transaction");
  const choices = new AcquisitionParts(db, () => {});
  const rows = db.query<Part,[]>(`
    SELECT m.id AS edition,m.book_id AS book,m.kind AS media,j.id AS writer,
      j.acquisition_id AS release,${liveExecution(db)} AS live,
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
          AND json_type(j.payload_json,'$.audioEditionRequestId') IS NULL
          AND json_type(j.payload_json,'$.repairReviewJobId') IS NULL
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
    if (raw) {
      let value: unknown;
      try { value = JSON.parse(raw.value_json); } catch { return; }
      const intent = staged.safeParse(value).data;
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
    choices.start({ id, version:id, owner:selection?.jobId ?? null, offers });
    parts.forEach(({writer,release,transfer},position) =>
      choices.bind({id,position,offer:offers[position]!,writer,release,transfer:transfer!}));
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
}
