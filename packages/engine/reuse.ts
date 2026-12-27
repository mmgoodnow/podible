import { sameBindings } from "./apply";
import { reuseBudget, reuseMatcher, validReusePolicy } from "./reuse-match";
import type { Action, Binding, Facts, Reason, ReuseManifest, ReuseRequest, Transfer } from "./values/engine";

type Add = Extract<Action, { kind: "reuse-add" }>;
const count = (n: number) => Number.isSafeInteger(n) && n >= 0;
const present = (s: Facts, release: string, identity?: string) => s.transfers.some(t =>
  t.state !== "absent" && (t.release === release || (!!identity && t.identity === identity)));

export function reuseRefusal(s: Facts, r: ReuseRequest): Reason | undefined {
  if (!r.wanted || !r.items.length) return "cancelled";
  if (r.blocked) return "excluded";
  if (r.registered || present(s, r.release, r.identity)) return "duplicate";
  const { maxInspections } = r.policy;
  if (!r.release || !r.revision || !Object.values(r.placement).every(Boolean) ||
      !validReusePolicy(r.policy) || !count(r.inspected ?? 0)) return "unapproved";
  if (maxInspections !== undefined && (!count(maxInspections) || (r.inspected ?? 0) >= maxInspections))
    return "exhausted";
  const files = new Set<string>();
  let available = 0;
  for (const source of r.sources) {
    if (!source.file || !source.revision || !source.name || !count(source.bytes) || files.has(source.file))
      return "unverified";
    files.add(source.file);
    if (!source.blocked && source.items.some(id => r.items.includes(id))) available += source.bytes;
  }
  if (!available || !count(available)) return "unavailable";
  if (r.bytes !== undefined) {
    const likely = Math.min(r.bytes, available);
    const budget = reuseBudget(r.policy, r.bytes, likely, r.bytes - likely);
    if (!count(r.bytes) || !r.bytes || !budget.enough || !budget.withinBudget) return "reuse-mismatch";
  }
}

// Count each piece that touches missing bytes once, including the portion in
// a neighbouring file. Only a client enforcing this hard ceiling on an
// isolated copy can accept a nonzero budget. Shared links always have zero.
export function reusePlan(s: Facts, r: ReuseRequest, manifest: ReuseManifest): Add | Reason {
  const refusal = reuseRefusal(s, r);
  if (refusal) return refusal;
  if (manifest.blocked) return "excluded";
  if (!manifest.identity || (r.identity && r.identity !== manifest.identity)) return "conflict";
  if (manifest.registered || present(s, r.release, manifest.identity)) return "duplicate";
  const sources = r.sources.filter(f => !f.blocked && f.items.some(i => r.items.includes(i)));
  const match = reuseMatcher(sources, f => f.bytes, f => f.name);
  const selected = new Set<string>(), bindings: Binding[] = [];
  let total = 0, likely = 0, touchEnd = 0, extra = 0;
  for (const [index, member] of manifest.members.entries()) {
    if (member.index !== index || !member.name || !count(member.bytes) ||
        !count(total + member.bytes)) return "unverified";
    const start = total;
    total += member.bytes;
    const { source, candidates } = match(member.bytes, member.name, member.role);
    if (source) {
      if (selected.has(source.file)) return "ambiguous";
      if (member.items && !member.items.some(i => r.items.includes(i) && source.items.includes(i)))
        return "conflict";
      selected.add(source.file);
      bindings.push({ index, file: source.file, revision: source.revision });
      likely += member.bytes;
    } else {
      if (member.role === "content" && candidates.length > 1) return "ambiguous";
      if (!r.policy.isolatedWrites) return "protected";
      const piece = manifest.pieceLength;
      if (!member.bytes || !piece || !count(piece)) return "unverified";
      const first = Math.max(touchEnd, Math.floor(start / piece) * piece);
      touchEnd = Math.ceil(total / piece) * piece;
      if (!count(touchEnd)) return "unverified";
      extra += touchEnd - first;
    }
  }
  if (!likely || !bindings.length) return "reuse-mismatch";
  extra -= Math.max(0, touchEnd - total);
  const budget = reuseBudget(r.policy, total, likely, extra);
  if (!budget.enough) return "reuse-mismatch";
  if (!budget.withinBudget) return "capacity";
  return { kind: "reuse-add", release: r.release, identity: manifest.identity, placement: r.placement,
    bindings: [bindings[0]!, ...bindings.slice(1)], access: extra ? "isolated-writes" : "read-only", extraBytes: extra };
}

export function confirmsReuse(action: Add, t: Transfer) {
  const { client, root, target, device } = action.placement;
  if (action.access === "read-only" && (t.state !== "seeding" || t.members.length !== action.bindings.length ||
      !t.members.every((m, i) => m.complete && m.index === action.bindings[i]?.index))) return false;
  return !!t.id && t.identity === action.identity && t.release === action.release &&
    t.authority === "managed" && t.protection === action.access && t.state !== "absent" && t.state !== "error" &&
    t.placement.client === client && t.placement.root === root && t.placement.target === target &&
    t.placement.device === device && sameBindings(action.bindings, t.bindings);
}
