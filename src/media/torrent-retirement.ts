import { ownsMaintenance } from "../worker/maintenance-operation";
import { testItemSchema, type TestItem } from "./torrent-retirement-types";
import { completeDaemonRecord, daemonRemovalProof, RemovalNotSent } from "./torrent-retirement-transmission";
import { permitsRemoval, executeRetirement, type RetirementEvidence, unusedRegistration } from "@podible/engine/retirement";
import { assertWorkerActive } from "../worker/context";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { observedSeedFloor, stewardshipBinding, stewardshipStatusPage, stewardshipPageTitles, stewardshipConnection, verifyStewardshipDirectory } from "./torrent-stewardship";
import { qualifiedRetirementEvidence, readRetirementEvidence, retirementDigest } from "./torrent-retirement-evidence";
import { eligibleDaemonRecord, privateRetirementDaemon, type RetirementDaemon, type RetirementDaemonSnapshot } from "./torrent-retirement-transmission";
import { createOrphanRetirementFence } from "./torrent-retirement-admission";
import { inspectTvPackRetirement, verifyPackAnchor, verifyPackCandidate, verifyTvPackRetirement, type PackRetirementLibrary } from "../tv/pack-retirement";
import {
  packRetirementLocatorSchema, retirementIntentSchema, retirementIntentViewSchema, retirementPreviewParamsSchema, retirementPreviewSchema,
  type PackRetirementLocator, type RetirementBinding, type RetirementConsumerSnapshot, type RetirementIntent, type TorrentRetirementFence,
} from "./torrent-retirement-types";

const maintenanceContract = {
  schema:retirementIntentSchema,
  operation:retirementIntentSchema.shape.operationId,
  revisions:(value:RetirementIntent) => value,
};
export type TorrentRetirementAdapters = { fence?: TorrentRetirementFence; daemon?: RetirementDaemon | null;
  now?: () => number; readIdentityDigest?: () => string;
  packLibrary?: PackRetirementLibrary;
  afterCheckpoint?: (stage: "intent-committed" | "dispatch-committed" | "remove-returned") => Promise<void> };
export type RetirementLocator = { source: "books" | "screen"; clientId: string; infoHash: string };
const locatorSchema = z.object({ source: z.enum(["books", "screen"]), clientId: z.string().regex(/^transmission:[a-f0-9-]{36}$/),
  infoHash: z.string().regex(/^[a-f0-9]{40}$/), operationId: z.string().uuid(), packNomination: packRetirementLocatorSchema.optional(),
  testItem: testItemSchema.optional() }).strict().refine(v => !v.testItem || !v.packNomination);
const consumerSchema = z.object({ completeInventory: z.boolean(), domainBindings: z.number().int().nonnegative(),
  activeConsumers: z.number().int().nonnegative(), activeAcquisitions: z.number().int().nonnegative(), activePublications: z.number().int().nonnegative(),
  bindingDigest: z.string(), configurationDigest: z.string().regex(/^[a-f0-9]{64}$/), revision: z.string().min(1) });
const view = (intent: RetirementIntent) => retirementIntentViewSchema.parse({ ...intent, recordOnly: true, filesDeleted: false });
export function findBinding(repo: BooksRepo, locator: RetirementLocator): RetirementBinding | null {
  const row = locator.source === "books" ? repo.bookTorrents.get(locator.infoHash) : repo.movies.torrent(locator.clientId, locator.infoHash);
  return row ? stewardshipBinding(repo, locator.source, { ...row }, locator.clientId) : null;
}
function consumersClear(snapshot: RetirementConsumerSnapshot, binding: RetirementBinding) {
  if (!unusedRegistration(binding.bindingDigest, snapshot))
    throw new Error("Orphan-only consumer inventory is incomplete or not empty");
}
function assertSameDaemon(intent: RetirementIntent, snapshot: RetirementDaemonSnapshot) {
  if (intent.clientId !== snapshot.clientId || intent.daemonIdentityDigest !== snapshot.identityDigest ||
      intent.daemonSessionDigest !== snapshot.sessionDigest || (snapshot.record && snapshot.record.id !== intent.daemonRecordId))
    throw new Error("Private daemon identity/session/record changed; removal is not replayed");
}
export class TorrentRetirement {
  constructor(private repo: BooksRepo, private adapters: TorrentRetirementAdapters = {}) {}
  canWithdraw(binding: RetirementBinding, snapshot: RetirementDaemonSnapshot) {
    const evidence = readRetirementEvidence(this.repo,binding.key);
    const floor = Math.max(observedSeedFloor(this.repo,binding),
      evidence?.bindingDigest === binding.bindingDigest ? evidence.actualSeedSeconds ?? 0 : 0);
    return permitsRemoval(daemonRemovalProof(binding,snapshot,(this.adapters.now ?? Date.now)()),null,
      floor,"minimum");
  }
  intent(operationId: string) {
    return this.repo.registrations.intent(operationId,maintenanceContract);
  }
  get(operationId: string) { const intent = this.intent(operationId); return intent ? view(intent) : null; }
  pending() {
    return this.repo.registrations.pendingIntents(maintenanceContract);
  }
  preview(input: z.input<typeof retirementPreviewParamsSchema> = {}) {
    const params = retirementPreviewParamsSchema.parse(input), now = (this.adapters.now ?? Date.now)();
    const fence = this.adapters.fence ?? createOrphanRetirementFence(this.repo, { globalMaintenanceHeld: () => false, readIdentityDigest: this.adapters.readIdentityDigest });
    const clientId = this.adapters.daemon === null ? null : this.adapters.daemon?.clientId ?? stewardshipConnection({})?.clientId ?? null;
    const current = stewardshipStatusPage(this.repo, params.source, params.offset, params.limit, clientId);
    const titles = stewardshipPageTitles(this.repo, current);
    return retirementPreviewSchema.parse({ ...params, nextOffset: current.nextOffset, automaticConfigured: !!clientId,
      sourceRows: current.sourceRows, scannedCount: current.scannedCount, excludedCount: current.excludedCount,
      recordOnly: true, filesDeleted: false, items: current.bindings.map((binding) => {
        const qualified = qualifiedRetirementEvidence(readRetirementEvidence(this.repo, binding.key), binding.bindingDigest, now);
        const blockers: string[] = [];
        let consumer: RetirementConsumerSnapshot | null = null;
        if (!qualified) blockers.push("Three complete, all-tracker unregistered announcements spaced at least 15 minutes apart with known, nonregressing seed counters are not proven.");
        {
          try { consumer = consumerSchema.parse(fence.inspect(binding)); consumersClear(consumer, binding); }
          catch { blockers.push("Complete zero-domain-binding/consumer/acquisition/publication proof is unavailable."); }
        }
        const review = this.repo.registrations.review({clientId:binding.clientId,infoHash:binding.hash});
        const active = this.repo.registrations.bindingOperation(binding.key);
        if (active || review.status === "pending" || review.status === "retired")
          blockers.push("A retirement intent or retired binding tombstone already exists.");
        if (review.status === "busy") blockers.push("An operation is using this registration.");
        const eligible = blockers.length === 0;
        const disposition = eligible ? "candidate"
          : review.status === "retired" ? "complete"
          : review.status === "pending" ? "pending"
          : active ? "unknown"
          : consumer?.completeInventory && (consumer.domainBindings > 0 || consumer.activeConsumers > 0 || consumer.activeAcquisitions > 0 || consumer.activePublications > 0) ? "protected" : "unknown";
        const explanation = disposition === "candidate" ? "Saved evidence qualifies this unused record for fresh background verification; removal has not been confirmed."
          : disposition === "protected" ? "Existing library references or active work protect this record."
            : disposition === "pending" ? "A retirement operation already exists; do not start a second operation."
              : disposition === "complete" ? "Record retirement was already confirmed; its retained binding history is not a new candidate."
                : "Required tracker or complete ownership/use evidence could not be verified. No retirement is authorized by this preview.";
        const ref = current.titleIds.get(binding.key), metadata = ref ? titles.get(`${ref.source}:${ref.id}`) : null;
        return { bindingKey: binding.key, media: binding.media, label: metadata?.titles[0]?.title ?? "Unavailable title",
          technicalLabel: binding.label, titles: metadata?.titles ?? [], disposition, explanation, evidenceQualified: qualified,
          eligible, blockers };
      }) });
  }
  /** The concrete default may remove only under owned durable execution and the participating global writer fence. */
  async execute(ctx: WorkerContext, job: JobRow, raw: RetirementLocator & { operationId: string; packNomination?: PackRetirementLocator; testItem?: TestItem }) {
    const input = locatorSchema.parse(raw);
    if (!ownsMaintenance(ctx) || ctx.repo !== this.repo || !ctx.activeLocks?.has("*")) throw new Error("Record retirement requires owned durable execution in the global maintenance lane");
    const active = () => assertWorkerActive(ctx); active();
    const intent = this.intent(input.operationId);
    const { packNomination, testItem } = input;
    if (intent && retirementDigest(intent.testItem ?? null) !== retirementDigest(testItem ?? null))
      throw new Error("Test retirement identity changed");
    if (intent && (intent.clientId !== input.clientId || intent.infoHash !== input.infoHash || intent.source !== input.source ||
      retirementDigest(intent.packNomination ?? null) !== retirementDigest(packNomination ?? null)))
      throw new Error("Retirement operation belongs to another binding");
    if (intent && ["retired", "aborted"].includes(intent.phase)) return { status: intent.phase, intent: view(intent), blockers: [] };
    if (packNomination && (input.source !== "screen" || (intent && !intent.packProof))) throw new Error("Invalid pack retirement intent");
    const concreteFence = createOrphanRetirementFence(this.repo, { globalMaintenanceHeld: () => ctx.activeLocks?.has("*") === true,
      readIdentityDigest: this.adapters.readIdentityDigest, testItem,
      ...(packNomination && { retainedTvHistory: (binding: RetirementBinding) => inspectTvPackRetirement(this.repo, packNomination, binding) }) });
    const fence = packNomination || testItem ? concreteFence : this.adapters.fence ?? concreteFence;
    const binding = findBinding(this.repo, input);
    if (!binding || (intent && (intent.bindingKey !== binding.key || intent.bindingDigest !== binding.bindingDigest)))
      return { status: "blocked", intent: intent ? view(intent) : null, blockers: ["binding-or-configuration-changed"] };
    if (!intent && packNomination && this.repo.registrations.bindingOperation(binding.key))
      return { status: "blocked", intent: null, blockers: ["existing-retirement-intent"] };
    let daemon: RetirementDaemon;
    if (this.adapters.daemon === null) return { status: "blocked", intent: intent ? view(intent) : null, blockers: ["private-daemon-unavailable"] };
    try { daemon = this.adapters.daemon ?? privateRetirementDaemon(); }
    catch { return { status: "blocked", intent: intent ? view(intent) : null, blockers: ["private-daemon-unavailable"] }; }
    if (daemon.clientId !== binding.clientId) return { status: "blocked", intent: intent ? view(intent) : null, blockers: ["foreign-daemon"] };
    const now = () => (this.adapters.now ?? Date.now)();
    const inspectConsumers = () => { const snapshot = consumerSchema.parse(fence.inspect(binding)); consumersClear(snapshot, binding); return snapshot; };
    const originCancelled = (value: RetirementIntent) => this.repo.getJob(value.jobId)?.status === "cancelled";
    const assertIntent = (value: RetirementIntent) => {
      active(); const current = findBinding(this.repo, input);
      if (!current || current.bindingDigest !== value.bindingDigest) throw new Error("Retirement binding changed");
      const consumer = inspectConsumers();
      if (retirementDigest(consumer.revision) !== value.consumerRevision || consumer.configurationDigest !== value.configurationDigest) throw new Error("Retirement consumer/configuration revision changed");
      fence.assert(binding, value.operationId, { id: value.fenceId, generation: value.fenceGeneration }, consumer);
    };
    const observe = async ():Promise<RetirementEvidence<RetirementIntent>> => {
      if (intent?.phase === "planned" && originCancelled(intent)) {
        return {kind:"abort",reason:"Origin execution cancelled before any remove dispatch."};
      }
      // A dispatched removal can reconcile confirmed absence on the same daemon after a restart.
      // A present record after a session change is never a replay target.
      active();
      if (!packNomination) { await verifyStewardshipDirectory(this.repo, binding); active(); }
      const snapshot = await daemon.read(binding, !!packNomination); active();
      if (intent) {
        if (snapshot.record === null && intent.phase !== "planned" &&
            snapshot.clientId === intent.clientId && snapshot.identityDigest === intent.daemonIdentityDigest) {
          return {kind:"absent"};
        }
        if (testItem && intent.phase === "planned") {
          try { assertIntent(intent); } catch {
            return {kind:"abort",reason:"Test request ownership changed before dispatch."};
          }
        } else if (!packNomination && !testItem) assertIntent(intent);
        if (intent.phase === "planned" && intent.clientId === snapshot.clientId && intent.daemonIdentityDigest === snapshot.identityDigest &&
            (intent.daemonSessionDigest !== snapshot.sessionDigest || (!!packNomination && snapshot.record?.id !== intent.daemonRecordId))) {
          return {kind:"abort",reason:"Private daemon session changed before any remove dispatch; original record and files were not changed."};
        }
        assertSameDaemon(intent, snapshot);
        if (originCancelled(intent)) return {kind:"blocked",blocker:"cancelled-dispatch-reconciliation-only"};
      }
      const evidence = readRetirementEvidence(this.repo, binding.key);
      let row: NonNullable<RetirementDaemonSnapshot["record"]>, packProof: RetirementIntent["packProof"], consumer: RetirementConsumerSnapshot;
      const packCheck = packNomination && (() => inspectTvPackRetirement(this.repo, packNomination, binding));
      const seedFloor = Math.max(intent?.packProof?.seedSeconds ?? 0, intent?.testSeedSeconds ?? 0,
        observedSeedFloor(this.repo, binding), evidence?.bindingDigest === binding.bindingDigest ? evidence.actualSeedSeconds ?? 0 : 0);
      if (testItem) {
        row = completeDaemonRecord(binding,snapshot);
        consumer = inspectConsumers();
      } else if (packCheck) {
        try {
          // Check cheap use/seed gates before contacting Plex or inspecting files.
          consumer = inspectConsumers();
          if (intent) assertIntent(intent);
          const pack = packCheck();
          row = verifyPackCandidate(pack, snapshot, seedFloor);
          const anchorDigest = await verifyTvPackRetirement(this.repo, pack, snapshot, daemon, active, this.adapters.packLibrary);
          if ((!intent && retirementDigest(inspectConsumers()) !== retirementDigest(consumer)) ||
              (intent?.packProof && intent.packProof.anchorDigest !== anchorDigest)) throw new Error("Pack proof changed");
          packProof = { anchorDigest, seedSeconds: row.secondsSeeding };
          if (intent) assertIntent(intent);
        } catch {
          active();
          if (intent?.phase === "planned") {
            return {kind:"abort",reason:"Pack proof no longer qualifies before dispatch; no remove was sent."};
          }
          return {kind:"blocked",blocker:"current-pack-proof-unavailable"};
        }
      } else {
        if (!qualifiedRetirementEvidence(evidence, binding.bindingDigest, now()))
          return {kind:"blocked",blocker:"all-tracker-evidence-not-qualified"};
        const proof = eligibleDaemonRecord(binding, snapshot, now());
        if (proof.trackers.trackerSetDigest !== evidence!.trackerSetDigest || proof.row.secondsSeeding < evidence!.actualSeedSeconds! ||
            proof.trackers.trackers.some((tracker, index) => tracker.announcedAt < evidence!.samples.at(-1)!.trackers[index]!.announcedAt))
          return {kind:"blocked",blocker:"current-daemon-evidence-changed"};
        row = proof.row;
        consumer = inspectConsumers();
      }
      const obligation = packCheck || testItem ? "minimum" : "confirmed-unregistered-orphan";
      return {
        kind:"present",observed:daemonRemovalProof(binding,snapshot,now()),obligation,
        seedFloor:() => Math.max(seedFloor,observedSeedFloor(this.repo,binding)),
        plan:proof => this.repo.registrations.plan(maintenanceContract,proof,() => {
          active(); const current = findBinding(this.repo, input);
          if (!current || current.bindingDigest !== binding.bindingDigest || this.repo.registrations.bindingOperation(binding.key))
            throw new Error("Binding changed or retirement already claimed");
          const fresh = inspectConsumers();
          if (retirementDigest(fresh) !== retirementDigest(consumer)) throw new Error("Consumer proof changed before retirement claim");
          const pending = this.pending();
          if (pending.length >= 5) throw new Error("Outstanding retirement reconciliation budget exhausted");
          const claim = fence.claim(binding, input.operationId, fresh);
          return { ...input, bindingKey: binding.key, bindingDigest: binding.bindingDigest,
            createdAt: new Date(now()).toISOString(), updatedAt: new Date(now()).toISOString(),
            daemonSessionDigest: snapshot.sessionDigest, daemonIdentityDigest: snapshot.identityDigest, daemonRecordId: row.id,
            proofDigest: retirementDigest([evidence, snapshot, fresh, packProof]), consumerRevision: retirementDigest(fresh.revision), configurationDigest: fresh.configurationDigest,
            fenceId: claim.id, fenceGeneration: claim.generation, jobId: job.id, executionKey: ctx.maintenance.key,
            ...(testItem && { testSeedSeconds: row.secondsSeeding }),
            ...(packProof && { packProof }),
            reason: testItem ? "Withdrawn test request met its seed minimum; record only."
              : packProof ? "Exact single episode displaced by a verified selected season pack; files must not be deleted."
              : "Durable orphan-only record retirement intent; files must not be deleted." };
        }),
        verify:async value => {
          if (!packCheck) { assertIntent(value); return true; }
          try {
            assertIntent(value);
            const anchor = await verifyTvPackRetirement(this.repo,packCheck(),snapshot,daemon,active,this.adapters.packLibrary);
            assertIntent(value);
            return anchor === value.packProof!.anchorDigest && !originCancelled(value);
          } catch { active(); return false; }
        },
        notSent:error => error instanceof RemovalNotSent,
        remove:(value,authorize) => daemon.removeRecord(binding,snapshot,obligation,checked => {
          if (!authorize(checked)) throw new Error("Final registration evidence changed");
        },packCheck ? async fresh => {
          const pack = packCheck();
          verifyPackCandidate(pack,fresh,Math.max(seedFloor,row.secondsSeeding));
          if (await verifyPackAnchor(pack,fresh,daemon,active) !== value.packProof!.anchorDigest)
            throw new Error("Pack daemon record changed immediately before dispatch");
        } : undefined),
        confirmAbsent:async value => {
          const after = await daemon.read(binding); active();
          if (!packCheck || after.record || after.clientId !== value.clientId || after.identityDigest !== value.daemonIdentityDigest)
            assertSameDaemon(value,after);
          return after.record === null;
        },
      };
    };
    const result = await executeRetirement<RetirementIntent>({
      prior:intent,active,observe,checkpoint:this.adapters.afterCheckpoint,
      advance:(value,phase,reason,proof) => this.repo.registrations.advance(maintenanceContract,value,phase,
        new Date(now()).toISOString(),reason,proof,() => {
          active();
          if (phase === "dispatching" || (!packNomination && !testItem)) assertIntent(value);
          if (phase === "dispatching" && originCancelled(value)) throw new Error("Dispatch origin cancelled");
        }),
    });
    return {status:result.status,intent:result.intent ? view(result.intent) : null,blockers:result.blockers};
  }
}
