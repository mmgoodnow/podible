import type { Acquisition, Action, Attempt, Binding, Change, Decision, Event, FeedDecision, FeedInput, FeedState, Reason, Slice, Wake } from "./values/engine";
import type { Id, Instant, Some } from "./values/evidence";
import { change, inputKey, sameBindings } from "./apply";
import { bestClaim, collect, compareId, fileReading, permitted, rankOffers, validDeclared, verified, versionBindings } from "./offer";
import { observation, receiptChanges } from "./receipts";
import { consider, eligible } from "./consider";

export { apply } from "./apply";

const identity = (...parts: (Id | number)[]) => parts.map(p => encodeURIComponent(p)).join(":");
function nonempty<T>(rows: readonly T[]): Some<T> {
  if (!rows.length) throw Error("Expected at least one entry");
  return rows as Some<T>;
}

type Turn = { id: Id, at: Instant, event: Event };

// Both entry points use the same decision boundary. Considering new evidence
// does not require a job, an acquisition or permission to touch a provider.
export function step(state: FeedState, input: FeedInput): FeedDecision;
export function step(state: Slice, input: Turn): Decision;
export function step(state: FeedState | Slice, { id, at, event }: FeedInput | Turn) {
  if ("items" in state) {
    if (event.kind !== "consider") throw Error("Expected discovery evidence");
    return consider(state, { id, at, event });
  }
  if (event.kind === "consider") throw Error("Expected discovery state");
  return advance(state, { id, at, event });
}

// Local accumulation keeps evaluation pure. Each effect is reserved separately,
// and every later decision uses the same fold as a restart from saved changes.
function advance(state: Slice, input: Turn): Decision {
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
      const delay = Math.max(1, Math.min(5000, s.policy.maxWaitMs));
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

  if (event.kind === "receipt") {
    const { receipt } = event;
    const action = s.intents.find(i => i.id === receipt.intent)?.action;
    if (!action || s.receipts.some(r => r.intent === receipt.intent)) {
      why(receipt.intent, "stale");
      return finish();
    }
    const result = receipt.result;
    const observations = receiptChanges(s, action, result);
    record({ kind: "record-receipt", receipt });
    for (const c of observations) record(c);
    if (result.kind === "unknown" && action.kind === "add") {
      for (const a of s.attempts) if (a.release === action.release && a.phase === "adding")
        setAttempt({ ...a, phase: "unknown" });
      why(action.release, "uncertain-effect", [receipt.intent]);
      return finish({ kind: "reconcile", original: receipt.intent, placement: action.placement });
    }
    if (result.kind === "invalid" || result.kind === "refused") {
      why(receipt.intent, result.reason);
      if (action.kind !== "get-file-list" && action.kind !== "add") return finish();
      for (const a of s.attempts) if (a.release === action.release && a.phase !== "rejected")
        setAttempt({ ...a, phase: "rejected", reason: result.reason });
    }
    if (result.kind === "unknown" || result.kind === "transient") {
      why(receipt.intent, result.reason);
      return finish();
    }
  } else {
    if (event.kind === "due" && (!s.wakes.some(w => w.id === event.wake.id && w.at === event.wake.at) ||
        event.wake.at > input.at)) return finish();
    record(observation(event));
    // A pushed batch already supplied candidates. A gap can still schedule
    // a search, but the first listing must not wait for a query to finish.
    if (event.kind === "batch" && event.input.key.work === s.catalog.work &&
        event.input.key.catalog === s.catalog.revision)
      for (const search of s.searches) if (search.status === "due")
        record({ kind: "set-search", search: { ...search, status: "waiting" } });
  }

  // A pending search or optional interpretation owns no transfer. All other
  // outstanding actions must settle before a competing mutation.
  if (s.intents.some(i => i.action.kind !== "search" && i.action.kind !== "assist" &&
      !s.receipts.some(r => r.intent === i.id))) return finish();
  const wanted = s.demands.filter(d => d.state === "wanted" &&
    eligible(s.catalog, d.item, input.at));
  const items = [...new Set(wanted.map(d => d.item))].sort(compareId);
  if (!items.length) {
    why(s.catalog.work, "cancelled");
    return finish();
  }

  // A request covering a pack receives one notice per actor and generation.
  // Only the initial acquisition can open this notification window.
  const done = s.acquisitions.find(a => a.phase === "satisfied" && items.every(item => a.items.includes(item)));
  if (done && event.kind === "receipt")
    return event.receipt.result.kind === "delivered" ? notify(done) : finish();
  function notify(a: Acquisition) {
    if (a.reason !== "obtain") return finish();
    for (const demand of [...wanted].sort((x, y) => compareId(x.item, y.item) || compareId(x.actor, y.actor))) {
      const { actor, item, generation } = demand;
      if (!a.items.includes(item) || s.notices.some(n => n.actor === actor && a.items.includes(n.item) && n.state !== "cancelled")) continue;
      const active = s.versions.find(v => v.item === item && v.status === "active");
      if (!active) continue;
      const notice = { actor, item, generation, version: active.id, state: "queued" as const };
      record({ kind: "set-notice", notice });
      return finish({ kind: "notify", notice });
    }
    return finish();
  }

  type Unsettled = Exclude<Acquisition, { phase: "satisfied" }>;
  let acquisition = s.acquisitions.find((a): a is Unsettled =>
    (a.phase === "open" || a.phase === "waiting") && items.some(item => a.items.includes(item)));
  if (!acquisition) {
    acquisition = { id: identity("acquisition", s.catalog.work, input.id), revision: "1", items: nonempty(items),
      phase: "open", reason: items.every(id => s.versions.some(v => v.item === id && v.status === "active")) ?
        "upgrade" : "obtain", remaining: { inspections: s.policy.maxInspections, alternatives: s.policy.maxAttempts, assistance: 0 } };
    setAcquisition(acquisition);
  }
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
  if (existing.some(a => a.phase === "unknown" || a.phase === "adding")) {
    why(owner.id, "uncertain-effect");
    return finish();
  }
  const receiving = existing.filter(a => a.phase === "receiving");
  const pending = new Set<Id>();
  for (const { release, transfer } of new Map(receiving.map(a => [a.release, a])).values()) {
    const t = s.transfers.find(row => row.id === transfer && row.release === release);
    const expected = fileReading(s, release, "declared");
    if (!t || !expected || t.authority !== "managed") {
      why(release, "unverified");
      return finish();
    }
    if (t.state !== "seeding" || !expected.files.members.every(m => t.members.some(r => r.index === m.index && r.complete))) {
      if (event.kind === "due" && event.wake.id === identity("transfer-poll", t.id))
        return finish({ kind: "observe-transfer", transfer: t.id });
      schedulePoll(t.id, "transfer-poll");
      for (const attempt of receiving) if (attempt.release === release) pending.add(attempt.item);
      continue;
    }
    for (const wake of s.wakes) if (wake.subject === t.id && wake.why === "transfer-poll")
      record({ kind: "cancel-wake", id: wake.id });
    const observed = fileReading(s, release, "observed");
    if (!observed) return finish({ kind: "inspect", release, transfer: t.id, expected: expected.files.key });
    if (!observed.reading) return finish({ kind: "read-files", key: observed.files.key });
    for (const a of receiving) {
      if (a.release !== release) continue;
      if (!verified(s, a).length) {
        setAttempt({ ...a, phase: "rejected", reason: "unverified" });
        why(a.item, "unverified", [a.id]);
      } else setAttempt({ ...a, phase: "checked" });
    }
  }

  for (const attempt of existing.filter(a => a.phase === "inspecting")) {
    const declared = fileReading(s, attempt.release, "declared");
    if (!declared?.reading || validDeclared(s, attempt).length) continue;
    setAttempt({ ...attempt, phase: "rejected", reason: "conflict" });
    why(attempt.item, "conflict", [attempt.release]);
  }

  const unread = s.batches.find(b => b.key.catalog === s.catalog.revision && b.key.work === s.catalog.work &&
    !s.readings.some(r => r.key.assistance.kind === "off" && inputKey(r.key.input) === inputKey(b.key)));
  if (unread) return finish({ kind: "read-listings", key: unread.key });
  const coverage = collect(s, items, s.attempts.filter(a => a.acquisition === owner.id));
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
  for (const version of versions) if (!s.versions.some(v => v.id === version.id)) {
    record({ kind: "stage-version", version: { ...version, status: "private" } });
    if (version.content.kind === "parts") why(version.item,
      version.content.availability === "complete" ? "complete-cover" : "best-effort", [version.id]);
  }
  const unresolved = items.filter(item => !pending.has(item) && !versions.some(v => v.item === item) &&
    (owner.reason !== "obtain" || !s.versions.some(v => v.item === item && v.status === "active")));
  const offer = unresolved.length ? rankOffers(s, coverage).find(o =>
    !o.prospects.some(p => pending.has(p.item)) && o.prospects.some(p => unresolved.includes(p.item))) : undefined;
  const search = s.searches.find(r => r.status === "due" && r.items.some(item => unresolved.includes(item)));
  const declared = offer && fileReading(s, offer.release, "declared");
  // An inspection already in flight has paid for its slot. Finish it even
  // when a fresh release would exceed this acquisition's budget.
  const inspecting = offer && attempts().some(a => a.release === offer.release && a.phase === "inspecting");
  const atLimit = !!offer && !inspecting && (!owner.remaining.alternatives || (!declared && !owner.remaining.inspections));
  // Unfinished transfers keep their own polls and grants. A disjoint release
  // can start immediately, but publication and handoff wait for the full
  // in-flight set. Never launch parallel attempts for one ordered work.
  if (pending.size && (!offer || atLimit || coverage.sequences.size)) return finish();
  // Ordered positions never become new demands or leave their acquisition.
  const handoff = unresolved.length > 0 && (atLimit || (!offer && !search)) && owner.reason === "obtain" &&
    !coverage.sequences.size && versions.every(v => v.content.kind === "whole");
  if (versions.length && (!unresolved.length || handoff)) {
    const destination = "library";
    const activations: Change[] = [];
    for (const v of versions) {
      const bindings = nonempty<Binding>(versionBindings(v));
      const publication = s.publications.find(p => p.version === v.id && p.destination === destination &&
        sameBindings(p.bindings, bindings));
      if (!publication) return finish({ kind: "publish", destination, version: v.id, bindings });
      if (publication.result.kind !== "ready")
        return poll(v.id, "publication-poll", { kind: "check-publication", destination, version: v.id, bindings });
      const previous = s.versions.find(old => old.item === v.item && old.status === "active")?.id ?? null;
      activations.push({ kind: "activate", item: v.item, version: v.id, previous, proofs: [publication.result.proof] });
    }
    for (const c of activations) record(c);
    if (handoff) why(owner.id, atLimit ? "exhausted" : "gap", unresolved);
    setAcquisition({ ...owner, phase: "satisfied", revision: input.id,
      ...(handoff && { remainingItems: unresolved }) });
    return notify(owner);
  }

  if (!offer) {
    if (search) {
      record({ kind: "set-search", search: { ...search, status: "waiting" } });
      return finish({ kind: "search", endpoint: search.endpoint, query: search.query, items: search.items });
    }
    if (owner.reason === "upgrade" && !attempts().some(a => a.phase === "checked")) {
      setAcquisition({ ...owner, phase: "satisfied", revision: input.id });
      why(owner.id, "not-better");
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
    if (atLimit) {
      setAcquisition({ ...owner, phase: "exhausted", revision: input.id });
      why(owner.id, "exhausted");
      return finish();
    }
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
  if (!declared.reading) return finish({ kind: "read-files", key: declared.files.key });
  const admission = permitted(s, release, declared.files.members.reduce((n, f) => n + f.bytes, 0));
  if (!admission) {
    why(release, "capacity");
    return finish();
  }
  for (const a of attempts().filter(a => a.release === release && a.phase === "inspecting")) {
    const bundle = bestClaim(s, validDeclared(s, a), a.item)?.claim;
    if (!bundle) {
      why(release, "conflict");
      for (const failed of attempts().filter(f => f.release === release)) setAttempt({ ...failed, phase: "rejected", reason: "conflict" });
      return finish();
    }
    setAttempt({ ...a, phase: "adding", candidate: { kind: "bundle", key: declared.reading.key, bundle: bundle.id } });
  }
  return finish({ kind: "add", release, expected: declared.files.key, placement: admission.placement,
    access: { kind: "isolated-writes" } });
}
