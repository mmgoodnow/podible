import { inputKey, sameBindings } from "./apply";
import type { Action, Change, Event, Receipt, Slice } from "./values/engine";

export function observation(event: Exclude<Event, { kind: "receipt" }>): Change {
  switch (event.kind) {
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

export function receiptChanges(s: Slice, action: Action, result: Receipt["result"]): Change[] {
  switch (result.kind) {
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
          ...result.batches.map(input => ({ kind: "save-batch" as const, input }))];
      break;
    case "listings-read":
    case "files-read":
      if (((action.kind === "read-files" && result.kind === "files-read") ||
           (action.kind === "read-listings" && result.kind === "listings-read")) &&
          inputKey(action.key) === inputKey(result.value.key.input))
        return [{ kind: "save-reading", reading: result.value }];
      break;
    case "file-list":
      if (action.kind === "get-file-list" && result.input.key.release === action.release &&
          result.input.key.stage === "declared")
        return [{ kind: "save-files", input: result.input }];
      break;
    case "transfer": {
      const original = action.kind === "reconcile" ? s.intents.find(i => i.id === action.original)?.action : action;
      if (original?.kind === "add" && original.release === result.value.release) {
        const { client, device, target, root } = original.placement;
        const p = result.value.placement;
        const trusted = p.client === client && p.device === device && p.target === target &&
          p.root === root && result.value.authority === "managed" && result.value.state !== "absent";
        return [{ kind: "record-transfer", transfer: result.value },
          ...s.attempts.filter(a => a.release === original.release && (a.phase === "adding" || a.phase === "unknown"))
            .map((attempt):Change => ({ kind: "set-attempt", attempt: trusted ?
              { ...attempt, phase: "receiving", transfer: result.value.id } : { ...attempt, phase: "unknown" } }))];
      }
      if (action.kind === "observe-transfer" && action.transfer === result.value.id)
        return [{ kind: "record-transfer", transfer: result.value }];
      break;
    }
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
      if (action.kind === "notify" && action.notice.item === result.notice.item &&
          action.notice.actor === result.notice.actor && action.notice.version === result.notice.version &&
          action.notice.generation === result.notice.generation)
        return [{ kind: "set-notice", notice: { ...result.notice, state: "delivered" } }];
      break;
    case "unknown":
    case "refused":
    case "invalid":
    case "transient": return [];
  }
  throw Error("Receipt does not match reserved action " + action.kind);
}
