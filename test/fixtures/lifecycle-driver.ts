import { apply, step } from "@podible/engine/step";
import type { Action, Decision, Event, Receipt, Slice } from "@podible/engine/values/engine";
import type { BatchKey, Coverage, Description, FileKey, Member, Some } from "@podible/engine/values/evidence";

export type Contribution = { item: string, positions?: Some<number>, end?: number, group?: string, encoding?: string, language?: string,
  quality?: Description["quality"], edition?: Description["edition"] };
export type Offer = { id: string, separate?: boolean, memberBytes?: number, contributions: Some<Contribution>, declared?: Some<Contribution>, observed?: Some<Contribution> };
export const part = (id: string, positions: Some<number>, end?: number, group = "standard"): Offer =>
  ({ id, contributions: [{ item: "item", positions, end, group }] });
export const many = <T>(rows: readonly T[]): Some<T> => [rows[0], ...rows.slice(1)];
export const isPublish = (action: Action): action is Action & { kind: "publish" } => action.kind === "publish";
export const basis = { work: "work", catalog: "catalog", format: "holdout", reader: "reader", schema: "schema" };
export const itemDemand = (item: string, actor = "a") => ({ id: actor + item, actor, item, generation: 1,
  purpose: "library", state: "wanted", source: "direct" } as const);

export function initial(ids: Some<string> = ["item"], playback: "gap-free" | "require-end" = "gap-free"): Slice {
  return {
    guards: [{ scope: "catalog", id: basis.work, revision: basis.catalog }],
    catalog: { work: basis.work, revision: basis.catalog, queries: [],
      items: ids.map(id => ({ id, format: basis.format, identity: [] })),
      fields: [{ key: "encoding", values: "name", evidence: "either", use: ["join", "quality"] },
        { key: "language", values: "name", evidence: "either", use: ["join", "identity"] }] },
    policy: { revision: "1", assistance: { mode: "off" }, maxAttempts: 8, maxBatch: 50, maxInspections: 8,
      maxWaitMs: 5000, maxPlans: 10, sequenceRules: [{ format: basis.format, playback }],
      profiles: ids.map(item => ({ item, profile: { tiers: [], exclude: [], prefer: [] } })) },
    searches: [{ status: "due", items: ids, endpoint: "source", query: "q" }],
    devices: [{ device: "device", online: true, reservedBytes: 0, availableBytes: 500 }],
    demands: ids.map(item => itemDemand(item)), admissions: [], readings: [], batches: [], extents: [], fileLists: [],
    acquisitions: [], attempts: [], transfers: [], files: [], versions: [], inspections: [], publications: [],
    defects: [], notices: [], ownership: [], intents: [], receipts: [], wakes: [],
  };
}

function coverage<T>(source: Contribution, value: T, description: Description): Coverage<T> {
  if (!source.positions) return { kind: "whole", content: value };
  return { kind: "parts", group: source.group!, parts: many(source.positions.map(position => ({ position, content: value }))),
    end: source.end ? { kind: "stated", total: source.end, basis: "count", cites: description.cites } : { kind: "open" } };
}
function describe(source: Contribution, listing: string): Description {
  return { id: listing + ":" + source.item, item: source.item, quality: source.quality ?? [["encoding", source.encoding ?? "a"]],
    edition: source.edition ?? (source.language ? [["language", source.language]] : []), observed: [],
    cites: [{ kind: "label", field: "position", listing }] };
}

// Replay one turn at a time with synthetic observations and a real JSON restart
// between every commit. A release can share a file or have one per item.
export function drive(s: Slice, releases: Offer[], revision = "first", mode: "normal" | "hold" | "arrival" | "before-add" = "normal",
  retained: Offer[] = []) {
  const batch: BatchKey = { ...basis, kind: "listings", batch: revision, revision };
  const at = (mode !== "arrival" && s.wakes[0]?.at) || "2026-01-01T00:00:00.000Z";
  const key = (release: string, stage: FileKey["stage"]) => ({ ...basis, release, revision: release + stage, kind: "files" as const, stage });
  const offer = (id:string) => [...releases,...retained].find(o => o.id === id)!;
  const members = (id:string) => many((offer(id).separate ? offer(id).declared ?? offer(id).contributions : [null])
    .map((_,index) => ({index,bytes:offer(id).memberBytes ?? 1})));
  const actions: Action[] = [];
  const admissions = releases.map(({ id }) => ({ release: id, approval: "granted" as const, revision,
    placement: { client: "client", target: id, root: "root", device: "device" } }));
  const input = () => ({ key: batch, listings: many(releases.map(({ id }) =>
    ({ id, source: { source: "source", externalId: id, revision }, bytes: members(id).reduce((sum,m)=>sum+m.bytes,0) }))) });
  function external(action: Action): Receipt["result"] {
    actions.push(action);
    switch (action.kind) {
      case "search": {
        s.admissions = admissions;
        if (!releases.length) return { kind: "discovery", search: { ...action, status: "empty" }, batches: [] };
        return { kind: "discovery", search: { ...action, status: "answered" }, batches: [input()] };
      }
      case "read-listings": return { kind: "listings-read", value: {
        key: { input: batch, assistance: { kind: "off" } }, results: many(releases.map(({ id, contributions }) => ({
          listing: id, leads: [], conflicts: [], unresolved: [], prospects: contributions.map(c =>
            ({ ...describe(c, id), coverage: coverage(c, "advertised" as const, describe(c, id)) })),
        }))) } };
      case "get-file-list": return { kind: "file-list", input: { key: key(action.release, "declared"), members: members(action.release) } };
      case "read-files": {
        const release = offer(action.key.release);
        return { kind: "files-read", value: { key: { input: action.key, assistance: { kind: "off" } },
          conflicts: [], unresolved: [], bundles: (release[action.key.stage] ?? release.contributions).map((c,index) => ({ ...describe(c, release.id),
            coverage: coverage<Some<Member>>(c, [{ index: release.separate ? index : 0, role: "primary" }], describe(c, release.id)) })) } };
      }
      case "add": return { kind: "transfer", value: { id: "t:" + action.release, release: action.release,
        placement: action.placement, authority: "managed", protection: action.access.kind, obligation: "open", seededSeconds: 0,
        state: mode === "normal" ? "seeding" : "receiving", bindings: [], members: members(action.release).map(({index}) => ({index, complete:mode === "normal"})) } };
      case "observe-transfer": return { kind: "transfer", value: {
        ...s.transfers.find(t => t.id === action.transfer)!, state: "seeding", members: s.transfers.find(t => t.id === action.transfer)!.members.map(m=>({...m,complete:true})),
      } };
      case "inspect": {
        const input = { ...key(action.release, "observed"), stage: "observed" as const };
        const indices = members(action.release);
        const files = many(indices.map(({index,bytes}) => {
          const id = indices.length === 1 ? action.release : action.release + ":" + index;
          return { id, revision: "f", device: "device", pathRef: id, bytes };
        }));
        return { kind: "inspected", input: { key: input, members:indices }, files,
          inspection: { input, id: action.release, checkedAt: at, transfer: action.transfer, expected: action.expected,
            bindings: many(files.map(({id,revision},index)=>({index,file:id,revision}))) } };
      }
      case "publish": return { kind: "publication", value: { id: "p:" + action.version,
        destination: action.destination, version: action.version, bindings: action.bindings,
        result: { kind: "ready", proof: "proof-" + action.version, at } } };
      case "notify": return { kind: "delivered", notice: action.notice };
      default: throw Error("Unexpected action " + action.kind);
    }
  }
  let event: Event = s.wakes.length ? { kind: "due", wake: s.wakes[0] } : { kind: "requested", demand: s.demands[0] };
  if (mode === "arrival") {
    s = { ...s, admissions: [...s.admissions, ...admissions] };
    event = { kind: "batch", input: input() };
  }
  for (let turn = 0; turn < 64; turn++) {
    const d: Decision = step(s, { id: revision + turn, at, event });
    s = JSON.parse(JSON.stringify(apply(s, d)));
    if (!d.effects.length || (mode === "before-add" && d.effects[0].action.kind === "add"))
      return { s, actions, adds: actions.flatMap(a => a.kind === "add" ? [a.release] : []),
      ready: s.versions.filter(v => v.status === "active"), reasons: d.reasons };
    const intent = d.effects[0];
    event = { kind: "receipt", receipt: { intent: intent.id, at, result: external(intent.action) } };
  }
  throw Error("Engine did not settle");
}
