export type ReuseFailure = { stage: "metainfo"; httpStatus: number | null } | { stage: "inventory" };

export function reuseFailure(code: unknown): ReuseFailure | null {
  if (code === "reuse-inventory") return { stage: "inventory" };
  if (code === "reuse-metainfo") return { stage: "metainfo", httpStatus: null };
  const match = typeof code === "string" && /^podible:metainfo-http:([1-5][0-9]{2})$/.exec(code);
  return match ? { stage: "metainfo", httpStatus: Number(match[1]) } : null;
}
