import { repairTransfer } from "./transfer-repair";
import { publicationRepair } from "./activation";
import type { Acquisition, Action, Attempt, Binding, Change, Decision, Facts, Guard, Input, Reason, Slice, Wake } from "./values/engine";
import type { Alias, InputKey, Id, ListingReading, Some } from "./values/evidence";
import { recoveryDue } from "./observation";
import { change, inputKey, sameBindings } from "./apply";
import { bestClaim, collect, compareId, contribution, currentPlan, replacementPlan, listingReading, fileReading, admissionFor, rankOffers, reusableVersion, validDeclared, verified, versionBindings, versionMembers } from "./offer";
import { bindPlan, failedPreflight } from "./plans";
import { sameTerms } from "./quality";
import { matchesBatch, observation, receiptChanges, reuseReading } from "./receipts";
import { alternatives } from "./reuse-candidates";
import { confirmsReuse, reusePlan, reuseRefusal } from "./reuse";
import { markAndSweep } from "./reachability";
import { reserveItems, canRefreshDemand, sameImport } from "./demand";

export { apply } from "./apply";

const identity = (...parts: (Id | number)[]) => parts.map(p => encodeURIComponent(p)).join(":");
function nonempty<T>(rows: readonly T[]): Some<T> {
  if (!rows.length) throw Error("Expected at least one entry");
  return rows as Some<T>;
}

export function emptySlice(guards: Some<Guard>): Facts {
  return { guards, catalog: null, policy: null, claims: [], demands: [], searches: [], batches: [],
    fileLists: [], readings: [], extents: [], acquisitions: [], attempts: [], admissions: [],
    transfers: [], files: [], inspections: [], versions: [], publications: [], defects: [],
    notices: [], ownership: [], devices: [], intents: [], receipts: [], wakes: [] };
}

function scoped(s: Facts): s is Slice {
  return !!s.catalog && !!s.policy;
}

// Every event, including a page with no known work and an observation with
// no active acquisition, is recorded and folded through the same decision.
export function step(state: Facts, input: Input): Decision {
  const { event } = input;
  const changes: Change[] = [];
  const reasons: Decision["reasons"][number][] = [];
  const wakes: Wake[] = [];
  let s = state;
  function record(c: Change) {
    changes.push(c);
    s = change(s, c);
  }
  function why(subject: Id, reason: Reason, evidence: readonly Id[] = []) {
    reasons.push({ subject, reason, evidence });
  }
  function finish(action?: Action): Decision {
    const guards = state.guards;
    const effects = action ? [{ id: identity("effect", input.id, action.kind), guards, action }] : [];
    return { guards, changes, effects, wakes, reasons };
  }
  function schedulePoll(subject: Id, why: "transfer-poll" | "publication-poll") {
    const id = identity(why, subject);
    if (!s.wakes.some(w => w.id === id)) {
      const delay = Math.max(1, Math.min(5000, policy.maxWaitMs));
      wakes.push({ id, at: new Date(Date.parse(input.at) + delay).toISOString(), subject, why });
    }
  }
  function poll(subject: Id, why: "transfer-poll" | "publication-poll", action: Action) {
    if (event.kind === "due" && event.wake.id === identity(why, subject)) return finish(action);
    schedulePoll(subject, why);
    return finish();
  }
  function setAttempt(attempt: Attempt) { record({ kind: "set-attempt", attempt }); }
  function setAcquisition(acquisition: Acquisition) { record({ kind: "set-acquisition", acquisition }); }

  if (event.kind === "layout-observed" || (s.catalog===null && s.guards.length===1 &&
      s.guards[0].scope==="transfer" && (event.kind==="due" ||
        event.kind==="receipt" && event.receipt.result.kind==="layout-observed"))) {
    const result=repairTransfer(s,input);
    for (const change of result.changes) record(change);
    if (result.wake) wakes.push(result.wake);
    why(s.guards[0].id,result.reason);
    return finish(result.action);
  }

  if (event.kind === "defect") {
    const { defect } = event;
    const evidence = defect.evidence;
    const demand = s.demands.some(d => d.item === defect.item && d.state === "wanted" &&
      (evidence.kind === "check" || (d.id === evidence.demand && d.actor === evidence.actor &&
        d.generation === evidence.generation)));
    const version = s.versions.find(v => v.item === defect.item && v.id === defect.version && v.status === "active");
    const source = defect.source;
    const bound = version && versionMembers(version).some(m => m.file === defect.file &&
      (!source || (m.reading.input.release === source.release &&
        (evidence.kind !== "check" || m.inspection === evidence.inspection) &&
        s.inspections.some(i => i.id === m.inspection && i.input.release === source.release &&
          i.expected?.revision === source.identity && i.bindings.some(b =>
            b.file === m.file && b.revision === m.revision && b.index === m.index)))));
    if (!demand || !version || ((defect.file || source) && !bound) || (evidence.kind === "check" && !source)) {
      why(defect.item, "unverified");
      return finish();
    }
  }
  if (event.kind === "reuse-candidates") {
    if (!scoped(s)) {
      why(input.id, "awaiting-evidence");
      return finish();
    }
    for (const candidate of alternatives(s, event)) {
      record({ kind: "queue-reuse", ...candidate });
      why(candidate.release, "reuse", candidate.versions);
    }
    if (!changes.length) why(input.id, "unmatched");
    return finish();
  }
  if (event.kind === "reuse") {
    const { request } = event;
    const { release, revision } = request;
    const reason = reuseRefusal(s, request) ??
      (s.reuse?.some(r => r.release === release || (request.identity && request.identity === r.identity))
        ? "duplicate" : undefined);
    why(release, reason ?? "reuse", [revision]);
    if (reason) return finish();
    record({ kind: "set-reuse", request });
    return finish({ kind: "reuse-metadata", release, revision });
  }
  if (event.kind === "collect") {
    const { graph } = event;
    const guarded = s.guards.some(g => g.scope === "owners" && g.id === "collection" && g.revision === graph.revision);
    const result = guarded && markAndSweep(event, input.at);
    if (!result) why(input.id, guarded ? "unverified" : "stale");
    else {
      record(result.sweep);
      if (result.next) wakes.push({ id: identity("retention", graph.revision), why: "retention",
        subject: "collection", at: result.next });
      if (result.protected.length) why(input.id, "protected", result.protected);
    }
    return finish();
  }
  if (event.kind === "reserve-items") {
    const allocation = reserveItems(event.request, Date.parse(input.at));
    record({ kind: "admit", allocation });
    for (const item of allocation.satisfied) why(item, "satisfied");
    for (const item of allocation.deferred) why(item, "ineligible");
    for (const owner of allocation.joined) why(owner, "joined");
    for (const batch of allocation.start) why(allocation.work, "reserved", batch);
    return finish();
  }
  if (event.kind === "receipt") {
    const { receipt } = event;
    const intent = s.intents.find(i => i.id === receipt.intent);
    const action = intent?.action;
    if (!action || s.receipts.some(r => r.intent === receipt.intent)) {
      why(receipt.intent, "stale");
      return finish();
    }
    const result = receipt.result;
    if (action.kind === "reuse-metadata" || action.kind === "reuse-add" || action.kind === "reuse-reconcile") {
      const request = s.reuse?.find(r => r.release === action.release);
      if (!request || intent.guards.some(g => !s.guards.some(r =>
        r.scope === g.scope && r.id === g.id && r.revision === g.revision)) ||
          (action.kind === "reuse-metadata" && action.revision !== request.revision)) {
        why(receipt.intent, "stale");
        return finish();
      }
      record({ kind: "record-receipt", receipt });
      if (result.kind === "unknown" && action.kind === "reuse-add") {
        why(action.release, "uncertain-effect", [receipt.intent]);
        return finish({ kind: "reuse-reconcile", original: receipt.intent, release: action.release,
          identity: action.identity, placement: action.placement });
      }
      if ("reason" in result) {
        why(action.release, result.reason);
        return finish();
      }
      if (action.kind === "reuse-metadata" && result.kind === "reuse-manifest") {
        const plan = reusePlan(s, request, result);
        why(action.release, typeof plan === "string" ? plan : "reuse", [result.identity]);
        return finish(typeof plan === "string" ? undefined : plan);
      }
      const original = action.kind === "reuse-reconcile" ?
        s.intents.find(i => i.id === action.original)?.action : action;
      if (original?.kind === "reuse-add" && result.kind === "transfer" && confirmsReuse(original, result.value)) {
        record({ kind: "record-transfer", transfer: result.value });
        why(action.release, "reuse", [result.value.id]);
      } else why(action.release, "conflict");
      return finish();
    }
    if (event.withdrawn) {
      const proof = event.withdrawn;
      if ((action.kind !== "add" && action.kind !== "reconcile") || !s.demands.length ||
          s.demands.some(d => !proof.some(w => w.state === "withdrawn" && w.id === d.id && w.item === d.item &&
            w.generation === d.generation && w.actor === d.actor && w.source === d.source)))
        throw Error("Unverified registration withdrawal");
      for (const d of s.demands) if (d.state !== "withdrawn")
        record({kind:"set-demand",demand:{...d,state:"withdrawn"}});
    }
    const observations = receiptChanges(s, action, result);
    record({ kind: "record-receipt", receipt });
    for (const c of observations) record(c);
    if (result.kind==="publication") {
      // An earlier member can lose its source while the last one is being verified.
      for (const staged of s.versions) {
        const from=staged.reusedFrom;
        if (!from || staged.status!=="private") continue;
        if ((staged.id===result.value.version && result.value.result.kind==="failed") ||
            !s.local?.some(l=>l.revision===from.revision && l.publication===from.publication &&
              l.version.item===from.item && !l.blocked)) {
          record({kind:"retire",version:staged.id});
          why(staged.item,"stale",[from.item,from.revision]);
        }
      }
    }
    // An acknowledged registration belongs to us even when it is no
    // longer wanted. Decide whether to start it only after recording it.
    if (event.registration) {
      const { demands: observed, catalog, maximumBytes } = event.registration;
      const demands = observed.filter(d => d.state === "wanted");
      if (event.withdrawn || (action.kind !== "add" && action.kind !== "reconcile") || result.kind !== "transfer" ||
          !observations.some(c => c.kind === "set-attempt" && c.attempt.phase === "receiving"))
        throw Error("Unbound registration observation");
      const { release } = result.value;
      const previous = s.demands.filter(d => d.state === "wanted");
      if (!scoped(s) || catalog !== s.catalog.revision || (s.importGrant || event.registration.importGrant
        ? !sameImport(s.importGrant,event.registration.importGrant) : !canRefreshDemand(s,observed,"registration"))) {
        why(release, "stale");
        return finish();
      }
      for (const old of previous) if (!demands.some(d => d.id === old.id))
        record({kind:"set-demand", demand:{...old,state:"withdrawn"}});
      for (const d of demands) if (!previous.some(old => old.id === d.id)) record({kind:"set-demand", demand:d});
      const admission = s.admissions.find(a=>a.release===release);
      const bytes = fileReading(s, release, "declared")?.files.members.reduce((n,m)=>n+m.bytes,0);
      if (admission && maximumBytes !== undefined && (bytes === undefined || bytes > maximumBytes)) {
        record({kind:"set-admission", admission:{...admission,approval:"denied"}});
        why(release, "oversize", [result.value.id]);
        for (const search of s.searches) if (search.status === "answered")
          record({kind:"set-search", search:{...search,status:"due"}});
      }
    }
    if (result.kind === "references") {
      const page = s.pages!.find(p => p.id === result.page)!;
      for (const row of page.listings) {
        const works = result.matches.filter(m => m.listings.includes(row.id)).map(m => m.work).sort(compareId);
        why(row.id, works.length ? "matched" : "unmatched", works);
      }
      return finish();
    }
    if (result.kind==="layout-missing") {
      const t=s.transfers.find(t=>t.id===result.transfer)!;
      if (t.protection==="isolated-writes" && !t.bindings.length && (t.state==="seeding" || t.missingLayout===result.revision) &&
          s.admissions.some(a=>a.release===t.release && a.approval==="granted") &&
          !s.repairs?.some(r=>r.transfer===t.id && r.rechecked)) {
        why(t.id,"repair",[result.revision]);
        return finish({kind:"recheck-transfer",transfer:t.id,revision:result.revision});
      }
      // No writable path remains. Keep custody and look for a peer.
      record({kind:"record-transfer",transfer:{...t,state:"error"}});
      why(t.id,"protected");
    }
    if (result.kind === "view-repaired") {
      why(result.target, "repaired", [result.revision]);
      return finish();
    }
    if (result.kind === "unknown" && action.kind === "add") {
      for (const a of s.attempts) if (a.release === action.release && a.phase === "adding")
        setAttempt({ ...a, phase: "unknown" });
      why(action.release, "uncertain-effect", [receipt.intent]);
      return finish({ kind: "reconcile", original: receipt.intent, placement: action.placement });
    }
    if (event.withdrawn) {
      if (result.kind !== "transfer" ||
          !observations.some(c => c.kind === "set-attempt" && c.attempt.phase === "receiving"))
        throw Error("Unresolved withdrawn registration");
      for (const a of s.acquisitions) if (a.phase === "open" || a.phase === "waiting")
        setAcquisition({ ...a, phase: "withdrawn", revision: input.id });
      why(result.value.release, "cancelled", [result.value.id]);
      return finish();
    }
    // A byte mismatch can only be reported by a preflight which performed
    // no client or filesystem mutation. Reconsider the full proposal and
    // authorize a separate write only if demand, capacity and quality hold.
    if (result.kind === "invalid" && result.reason === "reuse-mismatch" &&
        action.kind === "add" && action.access.kind === "read-only") {
      for (const a of s.attempts) if (a.release === action.release && a.phase === "adding")
        setAttempt({ ...a, phase:"inspecting" });
      why(receipt.intent, result.reason);
    } else if (result.kind === "invalid" || result.kind === "refused") {
      why(receipt.intent, result.reason);
      const original = action.kind === "reconcile" ? s.registrations?.find(i => i.id === action.original)?.action :
        action.kind === "observe-transfer" ? s.registrations?.find(i =>
          i.action.release === s.transfers.find(t => t.id === action.transfer)?.release)?.action : action;
      if (!original || (original.kind !== "get-file-list" && original.kind !== "add") ||
          (action !== original && (original.kind !== "add" || original.access.kind !== "read-only"))) return finish();
      for (const a of s.attempts) if (a.release === original.release && a.phase !== "rejected")
        setAttempt({ ...a, phase: "rejected", reason: result.reason });
    }
    if (result.kind === "unknown" || result.kind === "transient") {
      why(receipt.intent, result.reason);
      return finish();
    }
  } else {
    if (event.kind === "due") {
      const wake = s.wakes.find(w => w.id === event.wake.id);
      if (!wake || wake.at !== event.wake.at || wake.why !== event.wake.why || wake.subject !== event.wake.subject)
        return finish();
      // Notifications only advance the matching poll. Neither a transfer
      // completion nor a catalog update proves readiness.
      if (event.signal === "retry") {
        if (wake.why!=="retry" || s.searches.some(search=>(search.status==="unavailable" || search.status==="answered") &&
            search.retryAt && search.retryAt>input.at)) return finish();
      } else if (event.signal ? wake.why !== event.signal+"-poll" : wake.at > input.at) return finish();
      if (event.returning) {
        if (event.signal!=="transfer" || !scoped(s) || !canRefreshDemand(s,s.demands,"returning"))
          throw Error("Unverified returning demand");
        // Time without a claimant cannot count toward a stall. Re-observe
        // each managed transfer before granting any control or publication.
        for (const t of s.transfers) if (s.wakes.some(w=>w.why==="transfer-poll" && w.subject===t.id)) {
          const {progress:_,...transfer}=t;
          record({kind:"record-transfer",transfer:{...transfer,returning:true}});
        }
      }
    }
    record(observation(event));
    if (event.kind === "arrived") return finish({ kind: "lookup", page: event.page.id });
    if (event.kind === "view-observed") {
      const { target, revision } = event;
      const reason = s.guards.some(g=>g.scope==="publication" && g.id===target && g.revision===revision)
        ? publicationRepair(event) : "stale";
      if (typeof reason !== "string") {
        record(reason);
        why(target,"repair",reason.items);
        return finish();
      }
      why(target, reason, [revision]);
      return finish(reason === "repair" ? { kind: "repair-view", target, revision } : undefined);
    }
    if (event.kind === "batch") {
      const cached = event.reading ?? s.readings.find((r): r is ListingReading =>
        "results" in r && matchesBatch(event.input, r));
      if (cached && (event.reading || cached.key.input.batch !== event.input.key.batch))
        record(reuseReading([event.input], cached));
    }
  }

  if (!scoped(s)) {
    why(input.id, "awaiting-evidence");
    return finish();
  }
  const evaluation = s;
  const { catalog, policy } = s;
  function eligible(item: Id) {
    return catalog.items.some(i => i.id === item && !i.unknownEligibility &&
      (i.eligibleAt === undefined || i.eligibleAt <= input.at));
  }
  // A pending search or optional interpretation owns no transfer. All other
  // outstanding actions must settle before a competing mutation.
  if (s.intents.some(i => i.action.kind !== "search" && i.action.kind !== "assist")) return finish();
  const wanted = s.demands.filter(d => d.state === "wanted" && eligible(d.item));
  const receipt = event.kind === "receipt" ? event.receipt.result : undefined;
  const arrival = event.kind === "batch" ? event.input : receipt?.kind === "listings-read" ?
    s.batches.find(b => inputKey(b.key) === inputKey(receipt.value.key.input)) : undefined;
  // A listing can touch items in several ownership scopes. An assigned
  // item may act only in its reserved search or live acquisition. For
  // other items the most we can grant is a guarded assignment.
  const claims = s.claims ?? [];
  const target = new Set(wanted.map(d => d.item));
  if (s.importGrant && eligible(s.importGrant.item)) target.add(s.importGrant.item);
  const items = [...target].filter(item =>
    !claims.some(c => c.item === item) && (!arrival || s.searches.some(r => r.items.includes(item)) ||
      s.acquisitions.some(a => (a.phase === "open" || a.phase === "waiting") && a.items.includes(item))))
    .sort(compareId);
  // An explicit release list is a closed search space. A missing or
  // rejected choice cannot authorize an automatic search, including a
  // retry after restart. Other items in the same query can still search.
  const fixed = new Set(wanted.filter(d => d.pin?.kind === "release" || d.pin?.kind === "ordered").map(d => d.item));
  if (s.importGrant) fixed.add(s.importGrant.item);
  if (fixed.size) for (const search of s.searches) {
    if (search.status === "disallowed" || !search.items.some(id => fixed.has(id))) continue;
    record({kind:"set-search", search:{...search,status:"disallowed"}});
    const rest = search.items.filter(id => !fixed.has(id));
    if (rest.length) record({kind:"set-search",search:{...search,items:nonempty(rest)}});
  }
  if (event.kind === "requested" && event.restored) {
    // Recovery of the same playback satisfies the waiting initial request.
    // It grants no replacement, new transfer or second availability notice.
    const { restored } = event;
    if (!items.length || items.length !== restored.length || s.acquisitions.length || s.intents.length ||
        s.versions.length || wanted.some(d => d.pin) || items.some(item => !restored.some(r =>
          r.item === item && r.version && r.eviction && !s.defects.some(d => d.item === item && d.version === r.version)))) {
      why(input.id, "unverified");
      return finish();
    }
    setAcquisition({ id: identity("acquisition", catalog.work, input.id), revision: input.id,
      phase: "satisfied", reason: "obtain", items: nonempty(items),
      remaining: { inspections: policy.maxInspections, alternatives: policy.maxAttempts, assistance: 0 } });
    for (const row of restored) why(row.item, "satisfied", [row.version, row.eviction]);
    return finish();
  }
  if (arrival) {
    const key = arrival.key;
    if (key.work !== catalog.work || key.catalog !== catalog.revision) {
      why(key.batch, "stale");
      return finish();
    }
    const reading = s.readings.find((r): r is ListingReading =>
      "results" in r && r.key.input.batch === key.batch && matchesBatch(arrival, r));
    // A group must be assignable together. Another acquisition can continue
    // its ordinary work without authorizing just a fragment of a reuse.
    const free = claims.filter(c => !c.active && !c.owners.length && eligible(c.item) &&
      catalog.items.some(i => i.id === c.item && i.format === key.format)).map(c => c.item);
    const replacements = new Set(reading?.results.filter(row => replacementPlan(evaluation, row, free)));
    for (const { item, owners, active } of [...claims].sort((a, b) => compareId(a.item, b.item))) {
      const blocked = !catalog.items.some(i => i.id === item && i.format === key.format) ? "stale" :
        owners.some(o => o.delivered) ? "duplicate" : !eligible(item) ? "ineligible" :
        !wanted.some(d => d.item === item) ? "cancelled" : active === "unverified" ? "unverified" : undefined;
      if (blocked) {
        why(item, blocked);
        continue;
      }
      if (!reading) return finish({ kind: "read-listings", key });
      const incumbent = s.versions.find(v => v.item === item && v.status === "active");
      const entries = reading.results.filter(row => {
        if (replacements.has(row) && row.prospects.some(p => p.item === item)) return true;
        const claim = contribution(evaluation, row, item);
        const current = incumbent?.content;
        if (!claim || current?.kind !== "parts") return !!claim;
        const next = claim.coverage;
        if (next.kind === "whole") return true;
        return next.kind === "parts" &&
          (!sameTerms(incumbent!.quality, claim.quality) ||
           next.parts.some(p => p.position > current.parts.length) ||
           (next.end.kind === "stated" && next.end.total > current.parts.length));
      });
      // Reserve all participating items together, including a missing
      // member which could otherwise open a separate acquisition.
      const replacing = !!incumbent || entries.some(r => replacements.has(r));
      const recovering = incumbent && s.defects.some(d=>d.item===item && d.version===incumbent.id);
      const reason = !entries.length ? (incumbent ? "not-better" : "unresolved") :
        owners.length > 1 || owners[0]?.busy ? "busy" :
        owners[0]?.pendingAfterDelivery > policy.maxBatch ? "capacity" :
        recovering ? "recovery" : replacing ? "upgrade" : "initial";
      why(item, reason, entries.map(row => row.listing));
      if (reason === "initial" || reason === "upgrade" || reason === "recovery")
        record({ kind: "assign", item, reason, key, ...(owners.length && { owner: owners[0].owner }) });
    }
  }
  if (!items.length) {
    if (!reasons.length) why(s.catalog.work, wanted.length ? "awaiting-evidence" : "cancelled");
    return finish();
  }

  // A request covering a pack receives one notice per actor and generation.
  // Only the initial acquisition can open this notification window.
  const done = s.acquisitions.find(a => a.phase === "satisfied" && items.every(item => a.items.includes(item)));
  // A report can arrive after a no-improvement decision but before the
  // reservation closes. Reconsider its readings under the same authority
  // and budget. A receipt for an actual promotion must never be replayed.
  if (done && event.kind === "defect") {
    if (done.reason !== "upgrade" || done.remainingItems || s.publications.length || !items.includes(event.defect.item))
      return finish();
    const { remainingItems, ...owner } = done;
    setAcquisition({ ...owner, phase: "open", revision: input.id });
    why(event.defect.item, "defect", [event.defect.id]);
  }
  if (done && (event.kind==="receipt" || (event.kind==="due" && event.wake.why==="transfer-poll" &&
      s.repairs?.some(r=>r.transfer===event.wake.subject && r.restorations)))) {
    if (event.kind==="receipt" && (event.receipt.result.kind==="delivered" || event.receipt.result.kind==="notice-cancelled"))
      return notify(done);
    return restorePeers(done);
  }
  // Issuing a new download never grants write access to its predecessor.
  // Once the new files are active, offer those exact immutable bindings to
  // the previous registration. The adapter must verify the original pieces.
  function restorePeers(a:Acquisition) {
    for (const failed of s.attempts) {
      if (failed.acquisition!==a.id || failed.phase!=="rejected" || (failed.reason!=="no-progress" && failed.reason!=="unavailable") || !failed.transfer) continue;
      const old=s.transfers.find(t=>t.id===failed.transfer && t.release===failed.release);
      if (!old?.registration || old.authority!=="managed" || old.state==="seeding" || old.protection==="unverified" ||
          !s.admissions.some(r=>r.release===old.release && r.approval==="granted")) continue;
      const checked=s.attempts.find(t=>t.acquisition===a.id && t.item===failed.item && t.phase==="checked");
      const source=s.transfers.find(t=>t.id===checked?.transfer && t.state==="seeding" && t.authority==="managed");
      const inspection=source && s.inspections.find(i=>i.transfer===source.id && i.input.release===source.release);
      if (!source || !inspection || old.members.length!==inspection.bindings.length ||
          !inspection.bindings.every(b=>s.versions.some(v=>v.status==="active" && versionBindings(v).some(
            ref=>ref.file===b.file && ref.revision===b.revision)))) continue;
      const count=s.repairs?.find(r=>r.transfer===old.id)?.restorations ?? 0;
      const action={kind:"restore-transfer" as const,transfer:old.id,source:source.id,bindings:inspection.bindings};
      if (!count) return finish(action);
      if (old.state==="checking" && count<360) return poll(old.id,"transfer-poll",action);
    }
    return finish();
  }
  function notify(a: Acquisition) {
    if (a.reason !== "obtain") return restorePeers(a);
    for (const demand of [...wanted].sort((x, y) => compareId(x.item, y.item) || compareId(x.actor, y.actor))) {
      const { actor, item, generation } = demand;
      if (!a.items.includes(item) || s.notices.some(n => n.actor === actor && a.items.includes(n.item) &&
          (n.state !== "cancelled" || n.generation === generation))) continue;
      const active = s.versions.find(v => v.item === item && v.status === "active");
      if (!active) continue;
      const notice = { actor, item, generation, version: active.id, state: "queued" as const };
      record({ kind: "set-notice", notice });
      return finish({ kind: "notify", notice });
    }
    return restorePeers(a);
  }

  type Unsettled = Exclude<Acquisition, { phase: "satisfied" }>;
  let acquisition = s.acquisitions.find((a): a is Unsettled =>
    (a.phase === "open" || a.phase === "waiting") && items.some(item => a.items.includes(item)));
  const repair = items.some(item => s.versions.some(v => v.item === item && v.status === "active" &&
    s.defects.some(d => d.item === item && d.version === v.id && d.problem !== "withdrawn-release")));
  if (!acquisition) {
    // Withdrawing a member before the first turn leaves its reservation
    // intact. Only wanted members are eligible for selection or playback.
    const released = s.demands.filter(d => d.state === "withdrawn" && eligible(d.item)).map(d => d.item);
    const reserved = [...new Set([...items,...released])].sort(compareId);
    acquisition = { id: identity("acquisition", s.catalog.work, input.id), revision: "1", items: nonempty(reserved),
      phase: "open", reason: repair ? "repair" : items.every(id => s.versions.some(v => v.item === id && v.status === "active")) ?
        "upgrade" : "obtain", remaining: { inspections: s.policy.maxInspections, alternatives: s.policy.maxAttempts,
          assistance: policy.assistance.mode === "off" ? 0 : policy.assistance.limit } };
    setAcquisition(acquisition);
  }
  if (repair && acquisition.reason !== "repair") {
    acquisition = { ...acquisition, reason: "repair", revision: input.id };
    setAcquisition(acquisition);
  }
  const capacityId = identity("capacity", acquisition.id);
  const priorCapacity = s.wakes.find(w => w.id === capacityId);
  if (acquisition.phase === "waiting") {
    acquisition = { ...acquisition, phase: "open", revision: input.id };
    setAcquisition(acquisition);
    for (const wake of s.wakes) if (wake.why === "retry" && wake.subject === acquisition.id) {
      // A stream of inconclusive arrivals must not postpone a previously
      // scheduled search forever. A real search receipt replaces this time.
      if (event.kind === "batch") {
        const source = s.searches.find(r => r.status !== "disallowed" && r.items.some(id => items.includes(id)));
        if (source) record({ kind: "set-search", search: { ...source, retryAt: wake.at } });
      }
      record({ kind: "cancel-wake", id: wake.id });
    }
  }
  let owner: Unsettled = acquisition;
  if (event.kind === "due" && event.wake.why === "capacity" && event.wake.id === capacityId)
    return finish({ kind: "measure", device: event.wake.subject });
  if (event.kind === "due" && event.wake.why === "retry" && event.wake.subject === owner.id) {
    const source = s.searches.find(r => r.status !== "disallowed" && r.items.some(item => items.includes(item)));
    if (source) {
      const targets = source.items.filter(item => items.includes(item) &&
        !s.attempts.some(a => a.acquisition === owner.id && a.item === item && a.phase === "checked" &&
          s.versions.some(v => v.item === item && v.status === "private")));
      if (targets.length) {
        record({ kind: "set-search", search: { ...source, items: nonempty(targets), status: "waiting" } });
        return finish({ kind: "search", endpoint: source.endpoint, query: source.query, items: nonempty(targets) });
      }
    }
  }
  function attempts() {
    return s.attempts.filter(a => a.acquisition === owner.id && a.phase !== "rejected" && items.includes(a.item));
  }
  const existing = attempts();
  const eligibleSet = items.filter(item => owner.items.includes(item));
  if (existing.some(a => a.phase === "unknown" || a.phase === "adding")) {
    why(owner.id, "uncertain-effect");
    return finish();
  }
  const receiving = existing.filter(a => a.phase === "receiving");
  for (const { release, transfer } of new Map(receiving.map(a => [a.release, a])).values()) {
    const t = s.transfers.find(row => row.id === transfer && row.release === release);
    const expected = fileReading(s, release, "declared");
    if (!t || !expected || t.authority !== "managed") {
      why(release, "unverified");
      return finish();
    }
    // An elapsed window grants a search, never a deletion or a change
    // to a fixed selection. Hold the original while inspecting alternatives.
    const group = receiving.filter(a=>a.release===release);
    const progress = t.progress;
    if (t.missingLayout && !s.repairs?.some(r=>r.transfer===t.id && r.missing))
      return finish({kind:"inspect",release,transfer:t.id,expected:expected.files.key});
    if (t.seal && t.protection==="isolated-writes" &&
        s.admissions.some(a=>a.release===release && a.approval==="granted"))
      return finish({kind:"seal-transfer",transfer:t.id});
    if (t.protection==="isolated-writes" && group.every(a=>!fixed.has(a.item)) &&
        (group.some(a=>a.reason==="no-progress") || (receipt?.kind==="transfer" && receipt.value.id===t.id && recoveryDue(t)))) {
      if (!group.some(a=>a.reason==="no-progress")) {
        for (const a of group) setAttempt({...a,reason:"no-progress"});
        for (const r of s.searches) if (r.status!=="disallowed" && (!r.retryAt || Date.parse(r.retryAt)<=(progress?.now ?? Date.parse(input.at))) && r.items.some(id=>group.some(a=>a.item===id)))
          record({kind:"set-search",search:{...r,status:"due"}});
        why(release,"no-progress",[t.id]);
      }
      continue;
    }
    // A failed protected layout remains a managed registration. Its pieces
    // must never be repaired by a download, regardless of which poll or
    // reconciliation first established the mismatch.
    const mismatch = t.protection === "read-only" && t.state === "error";
    const denied = s.admissions.some(a => a.release === release && a.approval === "denied");
    if (!denied && !mismatch && (t.state !== "seeding" ||
        !expected.files.members.every(m => t.members.some(r => r.index === m.index && r.complete)))) {
      if (t.state === "stopped" && event.kind === "receipt" && (event.registration ||
            state.transfers.some(prior=>prior.id===t.id && (prior.state==="checking" || prior.returning)) ||
            s.repairs?.some(r=>r.transfer===t.id && r.rechecked)) &&
          receipt?.kind === "transfer" && receipt.value.id === t.id && t.protection !== "unverified" &&
          s.admissions.some(a => a.release === release && a.approval === "granted"))
        return finish({kind:"resume-transfer",transfer:t.id});
      if (event.kind === "due" && event.wake.id === identity("transfer-poll", t.id))
        return finish({ kind: "observe-transfer", transfer: t.id });
      schedulePoll(t.id, "transfer-poll");
      continue;
    }
    for (const wake of s.wakes) if (wake.subject === t.id && wake.why === "transfer-poll")
      record({ kind: "cancel-wake", id: wake.id });
    if (mismatch || denied) {
      const reason = denied ? "unapproved" :
        receipt?.kind==="layout-missing" && receipt.transfer===t.id ? "unavailable" : "conflict";
      if (reason==="unavailable") for (const search of s.searches)
        if (search.status!=="disallowed" && search.items.some(id=>group.some(a=>a.item===id)))
          record({kind:"set-search",search:{...search,status:"due"}});
      for (const a of receiving) if (a.release === release)
        setAttempt({ ...a, phase: "rejected", reason });
      why(release, reason, [t.id]);
      continue;
    }
    const observed = fileReading(s, release, "observed");
    if (!observed) return finish({ kind: "inspect", release, transfer: t.id, expected: expected.files.key });
    if (!observed.reading) return finish({ kind: "read-files", key: observed.files.key, ...(observed.hints && {hints:observed.hints}) });
    const valid = verified(s, receiving.filter(a => a.release === release), eligibleSet);
    for (const a of receiving) {
      if (a.release !== release) continue;
      if (!valid.some(v => v.item === a.item)) {
        setAttempt({ ...a, phase: "rejected", reason: "unverified" });
        why(a.item, "unverified", [a.id]);
      } else setAttempt({ ...a, phase: "checked" });
    }
  }

  const inspections = existing.filter(a => a.phase === "inspecting");
  for (const release of new Set(inspections.map(a => a.release))) {
    const declared = fileReading(s, release, "declared");
    if (declared && policy.maximumBytes!==undefined &&
        declared.files.members.reduce((sum,m)=>sum+m.bytes,0)>policy.maximumBytes) {
      for (const a of inspections) if (a.release===release) setAttempt({...a,phase:"rejected",reason:"oversize"});
      why(release,"oversize");
      continue;
    }
    if (declared?.hints && !declared.reading)
      return finish({kind:"read-files",key:declared.files.key,hints:declared.hints});
    if (!declared?.reading) continue;
    const plan = currentPlan(s, release, eligibleSet);
    if (plan && bindPlan(s, plan, declared.files, declared.reading)) continue;
    for (const attempt of inspections) {
      if (attempt.release !== release || (!plan && validDeclared(s, attempt).length)) continue;
      setAttempt({ ...attempt, phase: "rejected", reason: "conflict" });
      why(attempt.item, "conflict", [release]);
    }
  }

  const unread = s.batches.find(b => b.key.catalog === catalog.revision && b.key.work === catalog.work &&
    !listingReading(evaluation,b).reading);
  if (unread) {
    const {hints}=listingReading(evaluation,unread);
    return finish({ kind: "read-listings", key: unread.key, ...(hints && {hints}) });
  }
  // A transfer remains ours even when its original pack narrows. An attempt
  // for a withdrawn member cannot block a still-wanted member's publication.
  const held = attempts().filter(a=>a.phase==="receiving" && a.reason==="no-progress");
  const coverage = collect(s, items, s.attempts.filter(a => a.acquisition === owner.id && items.includes(a.item))
    .map(a=>held.includes(a) ? {...a,phase:"rejected" as const} : a), eligibleSet);
  for (const extent of coverage.extents) {
    const prior = s.extents.find(e => e.id === extent.id);
    if (!prior || prior.knownThrough !== extent.knownThrough || prior.end.kind !== extent.end.kind ||
        (prior.end.kind === "stated" && extent.end.kind === "stated" && prior.end.total !== extent.end.total) ||
        JSON.stringify(prior.evidence) !== JSON.stringify(extent.evidence))
      record({ kind: "set-extent", extent: { ...extent, revision: input.id } });
    const group = coverage.sequences.get(extent.id)!;
    if (group.base?.content.kind === "parts" && extent.knownThrough > group.base.content.parts.length) {
      const missing: number[] = [];
      for (let i = group.base.content.parts.length + 1; i <= extent.knownThrough && missing.length < s.policy.maxBatch; i++)
        missing.push(i);
      if (owner.reason !== "extend" || owner.missing.join() !== missing.join()) {
        owner = { ...owner, reason: "extend", items: [extent.item], extent: extent.id,
          baseVersion: group.base.id, missing: nonempty(missing), revision: input.id };
        setAcquisition(owner);
        why(extent.item, "new-parts", [extent.id]);
      }
    }
  }
  const { versions } = coverage;
  if (owner.reason!=="extend" && s.local?.length) for (const item of items) {
    if (s.attempts.some(a=>a.acquisition===owner.id && a.item===item)) continue;
    // Preserve an arriving upgrade or pack selection. A sibling publication
    // can replace the incumbent before starting a new search.
    if (s.versions.some(v=>v.item===item && v.status==="active") &&
        coverage.offers.some(o=>o.prospects.some(p=>p.item===item))) continue;
    const local=reusableVersion(s,item);
    if (local) {
      versions.push(local);
      why(local.item,"reuse",[local.reusedFrom!.item]);
    }
  }
  for (const version of versions) if (!s.versions.some(v => v.id === version.id)) {
    const held=wanted.some(d=>d.item===version.item && d.pin?.kind==="hold");
    record({ kind: "stage-version", version: { ...version, status: "private", ...(held && {held:true}) } });
    if (version.content.kind === "parts") why(version.item,
      version.content.availability === "complete" ? "complete-cover" : "best-effort", [version.id]);
  }
  const unresolved = items.filter(item => !versions.some(v => v.item === item) &&
    (owner.reason !== "obtain" || !s.versions.some(v => v.item === item && v.status === "active") ||
      coverage.offers.some(o => o.plan && o.prospects.some(p => p.item === item))));
  const ranked = unresolved.length ? rankOffers(s, coverage, unresolved) : [];
  // Do not displace part of a shared reservation if that strands one
  // of its other items. Alternatives may collectively cover the group.
  const covered = new Set(ranked.flatMap(o=>o.prospects.map(p=>p.item)));
  const incomplete = new Set(held.filter(a=>!covered.has(a.item)).map(a=>a.transfer));
  const protectedItems = new Set(held.filter(a=>incomplete.has(a.transfer)).map(a=>a.item));
  const offer = ranked.find(o=>!o.prospects.some(p=>protectedItems.has(p.item)));
  const partial = new Set([...coverage.sequences.values()].filter(seq => !seq.base && !seq.conflict &&
    seq.available.size && s.versions.some(v => v.item === seq.item && v.status === "active")).map(seq => seq.item));
  if (offer || partial.size) for (const pendingSearch of s.searches)
    if (pendingSearch.status === "due" && pendingSearch.items.some(item =>
        partial.has(item) || offer?.prospects.some(p => p.item === item)))
      record({ kind: "set-search", search: { ...pendingSearch, status: "waiting" } });
  const search = s.searches.find(r => r.status === "due" && r.items.some(item => unresolved.includes(item)));
  const declared = offer && fileReading(s, offer.release, "declared");
  // An inspection already in flight has paid for its slot. Finish it even
  // when a fresh release would exceed this acquisition's budget.
  const inspecting = offer && attempts().some(a => a.release === offer.release && a.phase === "inspecting");
  const rejected=new Set(s.attempts.filter(a=>a.acquisition===owner.id && a.phase==="rejected").map(a=>a.release));
  // The limit rejects a further candidate. An empty result can still wait
  // for discovery, with the same rejected attempts retained across wakes.
  const atLimit = !!offer && !inspecting && (rejected.size >= (policy.maxRejected ?? Infinity) ||
    !owner.remaining.alternatives || (!declared && !owner.remaining.inspections));
  // Preserve the original deadline through an intervening read-listings.
  if (priorCapacity) record({ kind: "cancel-wake", id: capacityId });
  // Compatible, disjoint contributions can start while others are receiving.
  // A reservation never authorizes publication, handoff or exhaustion.
  if (held.length && (atLimit || (!offer && !search))) {
    for (const a of held) {
      const {reason,...attempt}=a;
      setAttempt(attempt);
      const t=s.transfers.find(row=>row.id===a.transfer)!;
      if (t.progress) record({kind:"record-transfer",transfer:{...t,progress:{...t.progress,startedAt:t.progress.now,progressedAt:t.progress.now}}});
      if (!wakes.some(w=>w.subject===t.id)) schedulePoll(t.id,"transfer-poll");
    }
    return finish();
  }
  if (coverage.pending.size && !held.length && (!offer || atLimit)) return finish();
  // Only wait for space when a real offer would win with room available.
  // Keep the discovery and any paid inspection. A fresh listing can still
  // win immediately, and unrelated arrivals cannot postpone the measurement.
  if (!offer && unresolved.length && coverage.capacity.size) {
    const blocked = rankOffers(s, coverage, unresolved, "after-measurement").find(o => coverage.capacity.has(o.release) &&
      (inspections.some(a => a.release === o.release) ||
        (owner.remaining.alternatives && (owner.remaining.inspections || fileReading(evaluation, o.release, "declared")))));
    if (blocked) {
      const device = coverage.capacity.get(blocked.release)!;
      why(blocked.release, "capacity", [device]);
      setAcquisition({ ...owner, phase: "waiting", revision: input.id });
      wakes.push({ id: capacityId, subject: device, why: "capacity",
        at: priorCapacity?.at ?? new Date(Date.parse(input.at) + 60_000).toISOString() });
      return finish();
    }
  }
  // Ordered positions never become new demands or leave their acquisition.
  const handoff = unresolved.length > 0 && (atLimit || (!offer && !search)) && owner.reason === "obtain" &&
    !coverage.sequences.size && versions.every(v => v.content.kind === "whole");
  // In a pack of independent items, equal and better incumbents remain
  // selected. They need no handoff and cannot veto a verified improvement.
  const keep = owner.reason === "upgrade" && !coverage.sequences.size && !offer && !search &&
    unresolved.every(item => !attempts().some(a => a.item === item) &&
      s.versions.some(v => v.item === item && v.status === "active" && v.content.kind === "whole"));
  if (versions.length && (!unresolved.length || handoff || keep)) {
    const destination = "library";
    // A partial publication must explain the entire reservation before any
    // file is exposed. Reuse this same partition when closing the acquisition.
    const released = owner.items.filter(item => !items.includes(item) &&
      s.demands.some(d => d.item === item && d.state === "withdrawn"));
    // Only newly acquired items belong to this writer's transfer proof.
    const shared = versions.filter(v => v.reusedFrom).map(v => v.item).sort(compareId);
    const mixed = shared.length > 0 && shared.length < versions.length;
    const partition = mixed || handoff || released.length ? {
      items: nonempty(versions.filter(v => !mixed || !v.reusedFrom).map(v => v.item).sort(compareId)),
      ...(mixed && { sharedItems: nonempty(shared) }),
      remainingItems: handoff ? unresolved : [],
      ...(released.length && { releasedItems: nonempty(released) }),
    } : undefined;
    const activations: Change[] = [];
    for (const v of versions) {
      const bindings = nonempty<Binding>(versionBindings(v));
      const publication = s.publications.find(p => p.version === v.id && p.destination === destination &&
        sameBindings(p.bindings, bindings));
      const target = { destination, version: v.id, bindings, ...(partition && { handoff: partition }) };
      if (!publication) return finish({ kind: "publish", ...target });
      if (publication.result.kind !== "ready")
        return poll(v.id, "publication-poll", { kind: "check-publication", ...target });
      const previous = s.versions.find(old => old.item === v.item && old.status === "active")?.id ?? null;
      activations.push({ kind: "activate", item: v.item, version: v.id, previous, proofs: [publication.result.proof] });
    }
    for (const c of activations) record(c);
    if (handoff) why(owner.id, atLimit ? "exhausted" : "gap", unresolved);
    setAcquisition({ ...owner, phase: "satisfied", revision: input.id,
      ...(handoff && { remainingItems: unresolved }) });
    return notify(owner);
  }

  // Prefer questions about paid snatches. Only reconsider a listing when
  // the reader identified a specific ambiguity and a snatch is still possible.
  // Neither an upgrade nor a hard conflict warrants spending this budget.
  const assistance = policy.assistance;
  if ((atLimit || (!offer && !search)) && unresolved.length && owner.reason !== "upgrade" &&
      owner.remaining.assistance > 0 && assistance.mode !== "off" &&
      !s.intents.some(i=>i.action.kind==="search" || i.action.kind==="assist")) {
    const releases = new Set(s.attempts.filter(a=>a.acquisition===owner.id && a.phase==="rejected" &&
      a.reason==="conflict" && unresolved.includes(a.item)).map(a=>a.release));
    const entries:{key:InputKey,alias:Alias}[] = [...releases].sort(compareId).flatMap(release=>{
      const d=fileReading(evaluation,release,"declared");
      return d?.reading?.alias && !d.files.hints && !d.reading.bundles.length && !d.reading.conflicts.length
        ? [{key:d.files.key,alias:d.reading.alias}] : [];
    });
    if (!atLimit && owner.remaining.inspections && owner.remaining.alternatives &&
        rejected.size < (policy.maxRejected ?? Infinity)) {
      const seen=new Set<Id>();
      for (const batch of [...s.batches].reverse()) {
        if (batch.key.catalog!==catalog.revision || batch.key.work!==catalog.work) continue;
        const {reading}=listingReading(s,batch);
        for (const row of reading?.results ?? []) {
          if (seen.has(row.listing)) continue;
          seen.add(row.listing);
          const review=row.review;
          if (!review || row.prospects.length || row.conflicts.length || !unresolved.includes(review.item) ||
              rejected.has(row.listing)) continue;
          const listing=batch.listings.find(l=>l.id===row.listing);
          const placement=listing && admissionFor(s,listing.id,listing.bytes);
          if (!placement?.fits || placement.admission.revision!==listing?.source.revision) continue;
          entries.push({key:batch.key,alias:review.alias});
        }
      }
    }
    if (entries.length) {
      setAcquisition({...owner,revision:input.id,remaining:{...owner.remaining,assistance:owner.remaining.assistance-1}});
      return finish({kind:"assist",key:entries[0].key,model:assistance.model,
        request:{owner:owner.id,entries:nonempty(entries.slice(0,8))}});
    }
  }
  if (atLimit) {
    setAcquisition({ ...owner, phase: "exhausted", revision: input.id });
    why(owner.id, unresolved.every(item=>fixed.has(item)) ? "pin" : "exhausted");
    return finish();
  }
  if (!offer) {
    if (search) {
      record({ kind: "set-search", search: { ...search, status: "waiting" } });
      const targets=search.items.filter(item=>unresolved.includes(item));
      return finish({ kind: "search", endpoint: search.endpoint, query: search.query, items: nonempty(targets) });
    }
    if (owner.reason === "upgrade" && !partial.size && !attempts().some(a => a.phase === "checked")) {
      setAcquisition({ ...owner, phase: "satisfied", revision: input.id });
      why(owner.id, "not-better");
      return finish();
    }
    if (unresolved.length && unresolved.every(item => fixed.has(item))) {
      // Neither a periodic search nor a gap-free prefix can satisfy a
      // fixed list that has no remaining eligible contributor.
      setAcquisition({ ...owner, phase: "exhausted", revision: input.id });
      why(owner.id, "pin", unresolved);
      return finish();
    }
    const gap = coverage.sequences.size > 0 || attempts().some(a => a.phase === "checked");
    const retryable = s.searches.find(r => r.status !== "disallowed" && r.items.some(item => unresolved.includes(item)));
    if (gap || retryable) {
      setAcquisition({ ...owner, phase: "waiting", revision: input.id });
      wakes.push({ id: identity("retry", owner.id), subject: owner.id, why: "retry",
        at: retryable?.retryAt ?? new Date(Date.parse(input.at) + Math.max(1, s.policy.retryIntervalMs ?? s.policy.maxWaitMs)).toISOString() });
    }
    why(owner.id, gap ? "gap" : "awaiting-evidence");
    return finish();
  }
  const { release } = offer;
  if (!inspecting) {
    const remaining = { ...owner.remaining, alternatives: owner.remaining.alternatives - 1,
      inspections: owner.remaining.inspections - (declared ? 0 : 1) };
    setAcquisition({ ...owner, remaining, revision: input.id });
    for (const a of attempts()) if (a.phase === "inspecting") setAttempt({ ...a, phase: "rejected", reason: "not-better" });
    for (const prospect of offer.prospects) if (unresolved.includes(prospect.item)) setAttempt({ id: identity("attempt", owner.id, release, prospect.item),
      acquisition: owner.id, item: prospect.item, release, phase: "inspecting",
      candidate: { kind: "prospect", key: offer.reading.key, listing: release, prospect: prospect.id } });
    why(owner.id, "preferred", [release]);
  }
  if (!declared) return finish({ kind: "get-file-list", release, revision: offer.revision });
  if (!declared.reading) return finish({ kind: "read-files", key: declared.files.key, ...(declared.hints && {hints:declared.hints}) });
  const placement = admissionFor(s, release, declared.files.members.reduce((n, f) => n + f.bytes, 0));
  if (!placement?.fits) {
    why(release, "capacity");
    return finish();
  }
  const candidates = attempts().filter(a => a.release === release && a.phase === "inspecting");
  const bound = offer.plan && bindPlan(s, offer.plan, declared.files, declared.reading);
  if (offer.plan && (!bound || bound.bundles.length !== candidates.length || !offer.plan.sources.every(r =>
      candidates.some(a => a.item === r.prospect.item && (a.candidate.kind === "bundle" ?
        bound.bundles.find(b => b.item === a.item)?.id === a.candidate.bundle :
        a.candidate.prospect === r.prospect.id))))) {
    for (const a of candidates) setAttempt({ ...a, phase: "rejected", reason: "conflict" });
    why(release, "conflict");
    return finish();
  }
  for (const a of candidates) {
    const bundle = bound ? bound.bundles.find(b => b.item === a.item) : bestClaim(s, validDeclared(s, a), a.item)?.claim;
    if (!bundle) {
      why(release, "conflict");
      for (const failed of attempts().filter(f => f.release === release)) setAttempt({ ...failed, phase: "rejected", reason: "conflict" });
      return finish();
    }
    setAttempt({ ...a, phase: "adding", candidate: { kind: "bundle", key: declared.reading.key, bundle: bundle.id } });
  }
  const peers=held.filter(a=>candidates.some(c=>c.item===a.item));
  for (const a of peers) setAttempt({...a,phase:"rejected"});
  const peer=peers[0]?.transfer;
  return finish({ kind: "add", release, expected: declared.files.key, placement: placement.admission.placement,
    access: bound?.reuse && !failedPreflight(s, declared.files.key) ? { kind: "read-only", existing: nonempty(bound.reuse) } :
      { kind: "isolated-writes", ...(peer && {peer}) } });
}
