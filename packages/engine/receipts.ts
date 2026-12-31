import { advanceDownloadProgress } from "./observation";
import { inputKey, sameBindings } from "./apply";
import type { Action, BatchIndex, Change, Event, Facts, Receipt } from "./values/engine";
import type { ListingReading } from "./values/evidence";

// The delivery stamp can change when the same evidence reaches a different
// owner. Every content and interpretation revision must still match.
export function matchesBatch(input: BatchIndex, reading: ListingReading) {
  return reading.key.assistance.kind === "off" &&
    inputKey({ ...reading.key.input, batch: input.key.batch }) === inputKey(input.key) &&
    matchesRows(input, reading);
}

function matchesRows(input: BatchIndex, reading: ListingReading) {
  const ids = new Set(reading.results.map(r => r.listing));
  return ids.size === reading.results.length && ids.size === input.listings.length &&
    input.listings.every(row => ids.delete(row.id));
}

export function reuseReading(batches: readonly BatchIndex[], reading: ListingReading): Change {
  const batch = batches.find(b => matchesBatch(b, reading));
  if (!batch) throw Error("Cached reading does not match the evidence");
  return { kind: "save-reading", reading: { ...reading, key: { ...reading.key, input: batch.key } } };
}

export function observation(event: Exclude<Event, { kind: "layout-observed" | "receipt" | "collect" | "reserve-items" | "reuse" | "reuse-candidates" }>): Change {
  switch (event.kind) {
    case "arrived": return { kind: "save-page", page: event.page };
    case "view-observed": {
      const { kind, ...view } = event;
      return { kind: "record-view", view };
    }
    case "requested":
    case "withdrawn": return { kind: "set-demand", demand: event.demand };
    case "catalog": return { kind: "set-catalog", catalog: event.catalog };
    case "policy": return { kind: "set-policy", policy: event.policy };
    case "batch": return { kind: "save-batch", input: event.input };
    case "files": return { kind: "save-files", input: event.input };
    case "admission": return { kind: "set-admission", admission: event.admission };
    case "capacity": return { kind: "set-capacity", resource: event.resource };
    case "transfer-changed": return { kind: "record-transfer", transfer: event.transfer };
    case "defect": return { kind: "record-defect", defect: event.defect };
    case "due": return { kind: "cancel-wake", id: event.wake.id };
  }
}

export function receiptChanges(s: Facts, action: Action, result: Receipt["result"]): Change[] {
  switch (result.kind) {
    case "measured":
      if (action.kind === "measure" && result.resource.device === action.device)
        return [{ kind: "set-capacity", resource: result.resource }];
      break;
    case "references": {
      const page = s.pages?.find(p => p.id === result.page);
      if (action.kind === "lookup" && action.page === result.page && page &&
          result.matches.every(m => m.work.length > 0 && m.listings.length > 0 &&
            m.listings.every(id => page.listings.some(l => l.id === id)))) return [];
      break;
    }
    case "view-repaired": {
      const view = s.views?.find(v => v.target === result.target);
      if (action.kind === "repair-view" && action.target === result.target && action.revision === result.revision &&
          view && view.revision === result.revision)
        return [{ kind: "record-view", view: { ...view, view: "present" } }];
      break;
    }
    case "hints":
      // Keep late assistance as a receipt. It cannot authorize an add or
      // revise an already verified decision by itself.
      if (action.kind === "assist" && inputKey(action.key) === inputKey(result.input) &&
          action.model.model === result.model.model && action.model.prompt === result.model.prompt &&
          action.model.schema === result.model.schema) return [];
      break;
    case "discovery":
      if (action.kind === "search" && result.search.endpoint === action.endpoint &&
          result.search.query === action.query)
        return [{ kind: "set-search", search: result.search },
          ...result.batches.map(input => ({ kind: "save-batch" as const, input })),
          ...(result.reading ? [reuseReading(result.batches, result.reading)] : [])];
      break;
    case "listings-read":
    case "files-read":
      if (((action.kind === "read-files" && result.kind === "files-read") ||
           (action.kind === "read-listings" && result.kind === "listings-read" &&
             s.batches.some(b => inputKey(b.key) === inputKey(action.key) && matchesRows(b, result.value)))) &&
          inputKey(action.key) === inputKey(result.value.key.input))
        return [{ kind: "save-reading", reading: result.value }];
      break;
    case "file-list":
      if (action.kind === "get-file-list" && result.input.key.release === action.release &&
          result.input.key.stage === "declared")
        return [{ kind: "save-files", input: result.input }];
      break;
    case "transfer": {
      const {value,sample} = result;
      const prior = s.transfers.find(t=>t.id===value.id);
      if (prior && (prior.release!==value.release || prior.placement.client!==value.placement.client ||
          prior.placement.target!==value.placement.target || prior.placement.root!==value.placement.root ||
          (prior.registration && prior.registration!==value.registration) || (prior.identity && prior.identity!==value.identity)))
        throw Error("Transfer observation changed registration");
      const transfer = sample && (value.state==="receiving" || value.state==="error") ? {...value,progress:{
        ...advanceDownloadProgress({...sample,state:"downloading",complete:false},
          prior?.progress?.offline || sample.offline ? undefined : prior?.progress),offline:sample.offline,
      }} : value;
      const original = action.kind === "reconcile" ? s.registrations?.find(i => i.id === action.original)?.action : action;
      if (original?.kind === "add" && original.release === result.value.release) {
        const { client, device, target, root } = original.placement;
        const p = result.value.placement;
        const trusted = p.client === client && p.device === device && p.target === target &&
          p.root === root && result.value.authority === "managed" && result.value.state !== "absent";
        return [{ kind: "record-transfer", transfer },
          ...s.attempts.filter(a => a.release === original.release && (a.phase === "adding" || a.phase === "unknown"))
            .map((attempt):Change => ({ kind: "set-attempt", attempt: trusted ?
              { ...attempt, phase: "receiving", transfer: result.value.id } : { ...attempt, phase: "unknown" } }))];
      }
      if ((action.kind === "recheck-transfer" || action.kind === "observe-transfer" || action.kind === "resume-transfer" || action.kind === "seal-transfer" ||
          action.kind === "restore-transfer") && action.transfer === result.value.id && prior &&
          (action.kind!=="restore-transfer" || (transfer.protection==="read-only" && sameBindings(transfer.bindings,action.bindings))))
        return [{ kind: "record-transfer", transfer }];
      break;
    }
    case "layout-missing":
      if (action.kind==="inspect" && action.transfer===result.transfer && result.revision &&
          s.transfers.some(t=>t.id===result.transfer && t.release===action.release && t.authority==="managed")) return [];
      break;
    case "inspected":
      if (action.kind === "inspect" && action.release === result.input.key.release &&
          action.transfer === result.inspection.transfer && inputKey(result.input.key) === inputKey(result.inspection.input) &&
          (!result.inspection.expected || (action.expected && inputKey(action.expected) === inputKey(result.inspection.expected))))
        return [{ kind: "save-files", input: result.input },
          { kind: "record-inspection", inspection: result.inspection, files: result.files }];
      break;
    case "publication":
      if ((action.kind === "publish" || action.kind === "check-publication") &&
          action.destination === result.value.destination && action.version === result.value.version &&
          sameBindings(action.bindings, result.value.bindings))
        return [{ kind: "record-publication", publication: result.value }];
      break;
    case "delivered":
    case "notice-cancelled":
      if (action.kind === "notify" && action.notice.item === result.notice.item &&
          action.notice.actor === result.notice.actor && action.notice.version === result.notice.version &&
          action.notice.generation === result.notice.generation)
        return [{ kind: "set-notice", notice: { ...result.notice, state: result.kind === "delivered" ? "delivered" : "cancelled" } }];
      break;
    case "unknown":
    case "refused":
    case "invalid":
    case "transient": return [];
  }
  throw Error("Receipt does not match reserved action " + action.kind);
}
