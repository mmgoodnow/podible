import { advanceDownloadProgress } from "./observation";
import { inputKey, sameBindings } from "./apply";
import type { Action, BatchIndex, Change, Event, Facts, Receipt } from "./values/engine";
import type { BatchKey, Hints, ListingReading } from "./values/evidence";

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
    case "hints": {
      if (action.kind !== "assist" || inputKey(action.key) !== inputKey(result.input) ||
          action.model.model !== result.model.model || action.model.prompt !== result.model.prompt ||
          action.model.schema !== result.model.schema) break;
      const {request} = action;
      const policy = s.policy?.assistance;
      if (!request || !policy || policy.mode === "off" || policy.model.model !== result.model.model ||
          policy.model.prompt !== result.model.prompt || policy.model.schema !== result.model.schema ||
          !s.acquisitions.some(a=>a.id===request.owner && a.phase==="open")) return [];
      const changes: Change[] = [];
      const batches = new Map<BatchIndex,Hints<BatchKey>>();
      for (const index of new Set(result.accepted)) {
        const entry = request.entries[index];
        if (!Number.isInteger(index) || !entry || entry.key.catalog !== s.catalog?.revision) return [];
        const key=entry.key;
        if (key.kind==="listings") {
          const batch=s.batches.find(b=>inputKey(b.key)===inputKey(key));
          if (!batch || batch.hints) continue;
          const proposals=batches.get(batch)?.proposals ?? [];
          batches.set(batch,{input:key,model:result.model,reply:result.reply,
            proposals:[...proposals,{id:result.reply+"/"+index,hint:entry.alias}]});
          continue;
        }
        const files = s.fileLists.find(f=>inputKey(f.key)===inputKey(key));
        if (!files || files.hints) continue;
        const attempts = s.attempts.filter(a=>a.acquisition===request.owner && a.release===key.release &&
          a.phase==="rejected" && a.reason==="conflict" && s.demands.some(d=>d.item===a.item && d.state==="wanted") &&
          !s.attempts.some(b=>b.item===a.item && b.phase!=="rejected" && b.phase!=="checked"));
        if (!attempts.length) continue;
        changes.push({kind:"save-files",input:{...files,hints:{input:key,model:result.model,reply:result.reply,
          proposals:[{id:result.reply+"/"+index,hint:entry.alias}]}}});
        for (const {reason,...attempt} of attempts)
          changes.push({kind:"set-attempt", attempt:{...attempt,phase:"inspecting"}});
      }
      for(const [batch,hints] of batches) changes.push({kind:"save-batch",input:{...batch,hints}});
      return changes;
    }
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
          result.input.key.stage === "declared") {
        // Carry only confirmations for this exact listing into its metafile.
        // The reader must still find the same question and verify the files.
        const candidate=s.attempts.find(a=>a.release===action.release && a.phase==="inspecting")?.candidate;
        if (candidate?.kind==="prospect" && candidate.key.assistance.kind==="used") {
          const hints=s.batches.find(b=>inputKey(b.key)===inputKey(candidate.key.input))?.hints;
          if (hints && hints.reply===candidate.key.assistance.reply) {
            const proposals=hints.proposals.filter(({hint})=>hint.kind==="alias" && hint.words.every(({text})=>
              text.in==="listing" && text.id===action.release));
            if (proposals.length) return [{kind:"save-files",input:{...result.input,
              hints:{...hints,input:result.input.key,proposals}}}];
          }
        }
        return [{ kind: "save-files", input: result.input }];
      }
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
