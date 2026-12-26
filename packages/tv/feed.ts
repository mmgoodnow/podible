import { z } from "zod";

export const output = z.object({ matches: z.array(z.object({
  targetId: z.number().int().positive(), releaseIndexes: z.array(z.number().int().nonnegative()).min(1).max(100),
  reason: z.string().trim().min(1).max(2000),
})) });

const indexes = z.array(z.number().int().nonnegative()).max(50);
export const jointOutput = z.object({ matches: z.array(z.object({
  targetId: z.number().int().positive(), wanted: indexes, reuseOnly: indexes, reason: output.shape.matches.element.shape.reason,
})) });

export function unpackJoint(raw: unknown) {
  const shows = new Set<number>();
  return jointOutput.parse(raw).matches.flatMap(({ targetId, wanted, reuseOnly, reason }) => {
    const all = [...wanted, ...reuseOnly];
    if (shows.has(targetId) || !all.length || new Set(all).size !== all.length) throw new Error("Ambiguous TV release assignment");
    shows.add(targetId);
    return [
      ...(wanted.length ? [{ targetId, releaseIndexes: wanted, reuseOnly: false, reason }] : []),
      ...(reuseOnly.length ? [{ targetId, releaseIndexes: reuseOnly, reuseOnly: true, reason }] : []),
    ];
  });
}
