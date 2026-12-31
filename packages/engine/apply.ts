import type { Binding, Change, Decision, Facts, Receipt, Slice } from "./values/engine";
import type { Id, InputKey } from "./values/evidence";

export function inputKey(key: InputKey) {
  return JSON.stringify([key.work, key.catalog, key.format, key.reader, key.schema, key.revision,
    key.kind, ...(key.kind === "files" ? [key.release, key.stage] : [key.batch])]);
}

function put<T>(rows: readonly T[], row: T, key: (value: T) => string) {
  const at = rows.findIndex(value => key(value) === key(row));
  if (at === -1) return [...rows, row];
  const next = rows.slice();
  next[at] = row;
  return next;
}
const byId = (row: { id: Id }) => row.id;

export function sameBindings(left: readonly Binding[], right: readonly Binding[]) {
  return left.length === right.length && left.every(({ index, file, revision }, i) =>
    right[i].index === index && right[i].file === file && right[i].revision === revision);
}

// The journal keeps each reply. A running acquisition keeps only outstanding
// instructions and the evidence still needed for reconciliation or retry.
function settle(s: Facts, receipt: Receipt): Facts {
  if (!s.catalog || !s.policy) return { ...s, receipts: put(s.receipts, receipt, r => r.intent) };
  const { intent, result } = receipt;
  const action = s.intents.find(i => i.id === intent)?.action;
  if (!action) return s;
  const next = { ...s, intents: s.intents.filter(i => i.id !== intent) };
  if (action.kind === "add") {
    if (action.access.kind === "read-only" && result.kind === "invalid" && result.reason === "reuse-mismatch")
      return { ...next, failedPreflights: put(s.failedPreflights ?? [], action.expected, inputKey) };
    return { ...next, registrations: put(s.registrations ?? [], { id: intent, action }, r => r.action.release) };
  }
  const transfer = result.kind === "layout-missing" ? result.transfer :
    action.kind === "recheck-transfer" || action.kind === "restore-transfer" ? action.transfer : undefined;
  if (!transfer) return next;
  const prior = s.repairs?.find(r => r.transfer === transfer) ?? { transfer, restorations: 0 };
  const repair = result.kind === "layout-missing" ? { ...prior, missing: result.revision } :
    action.kind === "recheck-transfer" ? { ...prior, rechecked: action.revision } :
    { ...prior, restorations: prior.restorations + 1 };
  return { ...next, repairs: put(s.repairs ?? [], repair, r => r.transfer) };
}

// Fold committed records only. No policy, readers or effect execution participate in replay.
export function change(s: Facts, c: Change): Facts {
  switch (c.kind) {
    case "set-reuse": return { ...s, reuse: put(s.reuse ?? [], c.request, r => r.release) };
    case "queue-reuse": {
      const { kind, ...candidate } = c;
      return { ...s, reuseCandidates: put(s.reuseCandidates ?? [], candidate, r => r.release) };
    }
    case "preview-sweep": return s;
    case "sweep": return { ...s, sweep: c };
    case "admit": return { ...s, allocation: c.allocation };
    case "save-page": return { ...s, pages: put(s.pages ?? [], c.page, byId) };
    case "recover-items": return { ...s, recovery: c };
    case "record-view": return { ...s, views: put(s.views ?? [], c.view, v => v.target) };
    case "assign": {
      const { kind, ...assignment } = c;
      return { ...s, assignments: put(s.assignments ?? [], assignment, row =>
        JSON.stringify([row.item, inputKey(row.key)])) };
    }
    case "set-demand": return { ...s, demands: put(s.demands, c.demand, byId) };
    case "set-catalog": return { ...s, catalog: c.catalog };
    case "set-policy": return { ...s, policy: c.policy };
    case "set-search": return { ...s, searches: put(s.searches, c.search,
      r => JSON.stringify([r.endpoint, r.query, [...r.items].sort()])) };
    case "save-batch": return { ...s, batches: put(s.batches, c.input, r => r.key.batch) };
    case "save-files": return { ...s, fileLists: put(s.fileLists, c.input,
      r => JSON.stringify([r.key.release, r.key.stage])) };
    case "save-reading": return { ...s, readings: put(s.readings, c.reading,
      r => JSON.stringify([inputKey(r.key.input), r.key.assistance])) };
    case "set-admission": return { ...s, admissions: put(s.admissions, c.admission, r => r.release) };
    case "set-capacity": return { ...s, devices: put(s.devices, c.resource, r => r.device) };
    case "set-extent": return { ...s, extents: put(s.extents, c.extent, byId) };
    case "set-acquisition": return { ...s, acquisitions: put(s.acquisitions, c.acquisition, byId) };
    case "set-attempt": return { ...s, attempts: put(s.attempts, c.attempt, byId) };
    case "record-transfer": return { ...s, transfers: put(s.transfers, c.transfer, byId) };
    case "record-inspection": return { ...s, inspections: put(s.inspections, c.inspection, byId),
      files: c.files.reduce((rows, file) => put(rows, file, byId), s.files) };
    case "record-publication": return { ...s, publications: put(s.publications, c.publication, byId) };
    case "stage-version": return { ...s, versions: put(s.versions, c.version, byId) };
    case "activate": {
      const previous = s.versions.find(v => v.item === c.item && v.status === "active")?.id ?? null;
      if (previous !== c.previous || !s.versions.some(v => v.id === c.version && v.item === c.item && v.status === "private"))
        throw Error("Stale activation");
      return { ...s, versions: s.versions.map(v => v.id === c.version ? { ...v, status: "active" } :
        v.id === previous ? { ...v, status: "superseded" } : v) };
    }
    case "mark-lost":
    case "retire": return { ...s, versions: s.versions.map(v => v.id !== c.version ? v :
      { ...v, status: c.kind === "retire" ? "retired" : "lost" }) };
    case "record-defect": return { ...s, defects: put(s.defects, c.defect, byId) };
    case "set-notice": return { ...s, notices: put(s.notices, c.notice,
      r => JSON.stringify([r.actor, r.item, r.generation])) };
    case "record-receipt": return settle(s, c.receipt);
    case "cancel-intent": return { ...s, intents: s.intents.filter(r => r.id !== c.id) };
    case "cancel-wake": return { ...s, wakes: s.wakes.filter(r => r.id !== c.id) };
  }
}

// No change can remove a catalog or policy once it has been loaded.
type Applied<S> = S extends Slice ? Slice : Facts;
export function apply<S extends Facts>(s: S, decision: Decision): Applied<S> {
  if (decision.guards.some(g => !s.guards.some(r =>
    g.scope === r.scope && g.id === r.id && g.revision === r.revision))) throw Error("Stale decision");
  // A sweep is scoped to a single decision, including a negative decision
  // on revalidation. A preview cannot appear as a committed authorization.
  const { sweep: _, ...before } = s;
  const next = decision.changes.reduce<Facts>(change, before);
  return { ...next,
    intents: decision.effects.reduce((rows, intent) => put(rows, intent, byId), next.intents),
    wakes: decision.wakes.reduce((rows, wake) => put(rows, wake, byId), next.wakes) } as Applied<S>;
}
