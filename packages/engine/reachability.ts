import type { Event, ResourceRef, Sweep } from "./values/engine";

type Collection = Extract<Event, { kind: "collect" }>;
const kinds = new Set<ResourceRef["kind"]>(["item", "acquisition", "version", "publication", "transfer", "file", "location"]);
function key({ kind, id }: ResourceRef) {
  return kinds.has(kind) && typeof id === "string" && id.trim() ? kind + ":" + id : "";
}

function instant(value: string) {
  const time = Date.parse(value);
  return Number.isFinite(time) && new Date(time).toISOString() === value.replace(/(\d\d:\d\d:\d\d)Z$/,"$1.000Z") ?
    time : NaN;
}

// Only bounded, verified snapshots can prove absence. Roots and dependencies
// can cross every catalog boundary, so traversal is iterative and directional.
export function markAndSweep({ graph, candidates, release }: Collection, at: string) {
  const now = instant(at);
  if (!Number.isFinite(now) || graph.complete !== true || typeof graph.revision !== "string" || !graph.revision.trim()) return;
  const outgoing = new Map<string, string[]>();
  const managed = new Set<string>();
  const live = new Set<string>();
  for (const node of graph.nodes) {
    const id = key(node);
    if (!id || outgoing.has(id)) return;
    outgoing.set(id, []);
    if (node.kind==="location") {
      if (!node.location?.revision || !["object","projection"].includes(node.location.role) ||
          !["present","missing","unknown"].includes(node.location.presence)) return;
      if (node.location.presence==="unknown") live.add(id);
    } else if (node.managed === true) managed.add(id);
    else if (node.managed === false || node.kind === "transfer" || node.kind === "file") live.add(id);
  }
  for (const { from, to } of graph.edges) {
    const links = outgoing.get(key(from)), target = key(to);
    if (!links || !outgoing.has(target)) return;
    links.push(target);
  }
  if (release?.some(ref => ref.kind !== "item")) return;
  const released = new Set(release?.map(key));
  for (const id of released) if (!outgoing.has(id)) return;
  let earliest = Infinity;
  for (const { resource, reason, until } of graph.roots) {
    const id = key(resource);
    if (!outgoing.has(id)) return;
    if (released.has(id) && (reason === "retained" || reason === "demand")) continue;
    // Actual seeded duration, playback, unresolved ownership and unfinished
    // writes never expire on the wall clock.
    if (reason === "grace" && until !== undefined) {
      const end = instant(until);
      if (!Number.isFinite(end)) return;
      if (end <= now) continue;
      earliest = Math.min(earliest, end);
    }
    live.add(id);
  }
  // Set iteration visits each newly reached node once, even in a cycle.
  for (const id of live) for (const target of outgoing.get(id)!) live.add(target);

  const requested = new Map(candidates.map(ref => [key(ref), ref]));
  if (requested.size !== candidates.length) return;
  const resources: ResourceRef[] = [], protectedIds: string[] = [];
  for (const id of [...requested.keys()].sort()) {
    if (!outgoing.has(id)) return;
    if (live.has(id) || !managed.has(id)) protectedIds.push(id);
    else {
      const { kind, id: resource } = requested.get(id)!;
      resources.push({ kind, id: resource });
    }
  }
  const sweep: Sweep = { kind: release === undefined ? "sweep" : "preview-sweep",
    revision: graph.revision, resources };
  return { sweep, protected: protectedIds, next: Number.isFinite(earliest) ? new Date(earliest).toISOString() : undefined };
}
