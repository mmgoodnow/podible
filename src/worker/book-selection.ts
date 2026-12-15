import { z } from "zod";
import type { BooksRepo } from "../repo";
import { fingerprint } from "./selection";

const part = z.object({
  mediaType: z.enum(["audio","ebook"]), title: z.string(), provider: z.string(),
  url: z.string(), guid: z.string().nullable(), infoHash: z.string().nullable(),
  sizeBytes: z.number().nullable(), seeders: z.number().nullable(), leechers: z.number().nullable(),
  raw: z.record(z.string(), z.json()),
});
export const reviewedBooks = z.object({
  partIds: z.array(z.array(z.number().int().positive())).nullable(),
  decision: z.object({
    mode: z.enum(["deterministic","agent"]), trigger: z.enum(["none","forced","prior_failure","low_confidence"]),
    confidence: z.number(), reason: z.string(), error: z.string().nullable(),
    selections: z.array(z.object({
      manifestation: z.object({ label: z.string().nullable(), editionNote: z.string().nullable(), language: z.string().nullable() }),
      parts: z.array(part).min(1), matchingCopies: z.array(z.array(part)).optional(),
    })),
  }),
});

const remaining = reviewedBooks.extend({
  v:z.literal(1), sourceJob:z.number().int().positive(), position:z.number().int().nonnegative(),
  rules:z.string().length(64),
}).strict();

const key = (id:string) => "release-selection:book:" + z.string().regex(/^[0-9a-f]{64}$/).parse(id);

export function rankingDigest(plan: unknown, rules: string, backup: boolean) {
  return fingerprint([rules, backup, reviewedBooks.parse(plan)]);
}

// The discovery operation is gone by the time a transfer fails. Keep only
// the unused tail, bound to the incumbent, catalog identity and preferences.
// All parts share one recovery key; none can start its own competing edition.
export function retainBookChoices(repo:BooksRepo, sourceJob:number, rules:string, position:number,
  plan:z.infer<typeof reviewedBooks>) {
  // Even without a backup, two failed parts must share one fresh search.
  if (position + 1 >= plan.decision.selections.length && plan.decision.selections[position]?.parts.length === 1) return;
  const next = remaining.parse({
    v:1, sourceJob, position, rules, partIds:plan.partIds?.slice(position+1) ?? null,
    decision:{...plan.decision,selections:plan.decision.selections.slice(position+1)},
  });
  const id = fingerprint(next);
  repo.setJsonState(key(id),next);
  return id;
}

export function readBookChoices(repo:BooksRepo, id:string, rules:string) {
  const next = remaining.parse(repo.getJsonState(key(id)));
  if (fingerprint(next) !== id) throw new Error("Mismatched book alternatives");
  if (rules !== next.rules || !next.decision.selections.length) return;
  return reviewedBooks.parse(next);
}
