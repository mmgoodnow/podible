import type { displacement } from "@podible/lifecycle/retirement";
import type { RegistrationJournal } from "@podible/lifecycle/registration";
import { retireDaemonRecord, type Qualification } from "./transfer-controls";
import { testItemSchema, type TestItem } from "./torrent-retirement-types";
import { completeDaemonRecord } from "./torrent-retirement-transmission";
import { unusedRegistration } from "@podible/engine/retirement";
import { z } from "zod";
import { observedSeedFloor, findBinding, stewardshipBindingPage, stewardshipPageTitles, stewardshipConnection, verifyStewardshipDirectory } from "./torrent-stewardship";
import { qualifiedRetirementEvidence, readRetirementEvidence, retirementDigest } from "./torrent-retirement-evidence";
import { eligibleDaemonRecord, privateRetirementDaemon, type RetirementDaemon, type RetirementDaemonSnapshot } from "./torrent-retirement-transmission";
import { createOrphanRetirementFence, idleTorrentUseRevision } from "./torrent-retirement-admission";
import { inspectCanonicalTv, verifyPackAnchor, verifyPackCandidate, verifyTvPackRetirement } from "../tv/retirement-proof";
import {
  replacementSchema, retirementIntentSchema, retirementIntentViewSchema, retirementPreviewParamsSchema, retirementPreviewSchema,
  type RegistrationProof, type RetirementBinding, type RetirementConsumerSnapshot, type RetirementIntent, type TorrentRetirementAdapters,
} from "./torrent-retirement-types";

const maintenanceContract = {
  schema:retirementIntentSchema,
  operation:retirementIntentSchema.shape.operationId,
  revisions:(value:RetirementIntent) => value,
};
export type { TorrentRetirementAdapters } from "./torrent-retirement-types";
export type RetirementLocator = { source: "books" | "screen"; clientId: string; infoHash: string };
const locatorSchema = z.object({ source: z.enum(["books", "screen"]), clientId: z.string().regex(/^transmission:[a-f0-9-]{36}$/),
  infoHash: z.string().regex(/^[a-f0-9]{40}$/), operationId: z.string().uuid(), replacement: replacementSchema.optional(), packNomination: retirementIntentSchema.shape.packNomination,
  withdrawnWork: retirementIntentSchema.shape.withdrawnWork, testItem: testItemSchema.optional() }).strict()
  .refine(v => [v.testItem,v.replacement,v.packNomination,v.withdrawnWork].filter(Boolean).length<=1);
const consumerSchema = z.object({ completeInventory: z.boolean(), domainBindings: z.number().int().nonnegative(),
  activeConsumers: z.number().int().nonnegative(), activeAcquisitions: z.number().int().nonnegative(), activePublications: z.number().int().nonnegative(),
  bindingDigest: z.string(), configurationDigest: z.string().regex(/^[a-f0-9]{64}$/), revision: z.string().min(1) });
const view = (intent: RetirementIntent) => retirementIntentViewSchema.parse({ ...intent, recordOnly: true, filesDeleted: false });
function consumersClear(snapshot: RetirementConsumerSnapshot, binding: RetirementBinding) {
  if (!unusedRegistration(binding.bindingDigest, snapshot))
    throw new Error("Orphan-only consumer inventory is incomplete or not empty");
}
function assertSameSession(intent: RetirementIntent, snapshot: RetirementDaemonSnapshot) {
  if (intent.daemonSessionDigest !== snapshot.sessionDigest || (snapshot.record && snapshot.record.id !== intent.daemonRecordId))
    throw new Error("Private daemon identity/session/record changed; removal is not replayed");
}
type RetirementInventory = Parameters<typeof createOrphanRetirementFence>[0] &
  Parameters<typeof inspectCanonicalTv>[0] & Parameters<typeof verifyTvPackRetirement>[0] &
  Parameters<typeof observedSeedFloor>[0] & Parameters<typeof stewardshipBindingPage>[0] &
  Partial<Parameters<typeof stewardshipPageTitles>[0]> & {
    engineRetirement(pair:NonNullable<ReturnType<typeof displacement>>,binding:RetirementBinding,
      ports:Pick<TorrentRetirementAdapters,"movieLibrary"|"packLibrary">): RegistrationProof | null;
    withdrawnRegistration(work:string,binding:RetirementBinding): RegistrationProof & {history:NonNullable<RetirementBinding["displaced"]>};
    displacement(ref:{clientId:string;infoHash:string},replacement:string):ReturnType<typeof displacement>;
    registrations: Pick<RegistrationJournal, "intent" | "pendingIntents" | "bindingOperation" | "plan" | "advance">;
  };

export class TorrentRetirement {
  constructor(private repo: RetirementInventory, private adapters: TorrentRetirementAdapters = {}) {}
  intent(operationId: string) {
    return this.repo.registrations.intent(operationId,maintenanceContract);
  }
  get(operationId: string) { const intent = this.intent(operationId); return intent ? view(intent) : null; }
  pending() {
    return this.repo.registrations.pendingIntents(maintenanceContract);
  }
  reviewOrphan(binding: RetirementBinding, now: number) {
    const fence = this.adapters.fence ?? createOrphanRetirementFence(this.repo, { globalMaintenanceHeld: () => false, readIdentityDigest: this.adapters.readIdentityDigest });
    const qualified = qualifiedRetirementEvidence(readRetirementEvidence(this.repo, binding.key), binding.bindingDigest, now);
    const blockers: string[] = [];
    let consumer: RetirementConsumerSnapshot | null = null;
    if (!qualified) blockers.push("Three complete, all-tracker unregistered announcements spaced at least 15 minutes apart with known, nonregressing seed counters are not proven.");
    try { consumer = consumerSchema.parse(fence.inspect(binding)); consumersClear(consumer, binding); }
    catch { blockers.push("Complete zero-domain-binding/consumer/acquisition/publication proof is unavailable."); }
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
    return { qualified, eligible, disposition, blockers };
  }
  preview(input: z.input<typeof retirementPreviewParamsSchema> = {}) {
    const params = retirementPreviewParamsSchema.parse(input), now = (this.adapters.now ?? Date.now)();
    const clientId = this.adapters.daemon === null ? null : this.adapters.daemon?.clientId ?? stewardshipConnection({})?.clientId ?? null;
    const current = stewardshipBindingPage(this.repo, params.source, params.offset, params.limit, clientId);
    const read = this.repo.readStewardshipTitles;
    if (!read) throw Error("No title reader for retirement preview");
    const titles = stewardshipPageTitles({ readStewardshipTitles: input => read.call(this.repo, input) }, current);
    return retirementPreviewSchema.parse({ ...params, nextOffset: current.nextOffset, automaticConfigured: !!clientId,
      sourceRows: current.sourceRows, scannedCount: current.scannedCount, excludedCount: current.excludedCount,
      recordOnly: true, filesDeleted: false, items: current.bindings.map((binding) => {
        const { qualified, eligible, disposition, blockers } = this.reviewOrphan(binding, now);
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
  async execute(ctx: { key: string; active(jobId: number): void }, job: { id: number },
    raw: RetirementLocator & { operationId: string; withdrawnWork?:string; replacement?:string; packNomination?:RetirementIntent["packNomination"]; testItem?: TestItem }) {
    const input = locatorSchema.parse(raw);
    if (!ctx.key || !ctx.active) throw new Error("Record retirement requires owned durable execution in the global maintenance lane");
    const active = () => ctx.active(job.id);
    active();
    const intent = this.intent(input.operationId);
    const { packNomination, testItem, withdrawnWork } = input;
    if (packNomination && (!intent || input.replacement)) throw Error("Invalid legacy retirement");
    const replacement = input.replacement;
    const historical = !!(replacement || withdrawnWork || packNomination);
    if (intent && retirementDigest(intent.testItem ?? null) !== retirementDigest(testItem ?? null))
      throw new Error("Test retirement identity changed");
    if (intent && (intent.clientId !== input.clientId || intent.infoHash !== input.infoHash || intent.source !== input.source || intent.replacement !== input.replacement || intent.withdrawnWork !== withdrawnWork ||
      retirementDigest(intent.packNomination ?? null) !== retirementDigest(packNomination ?? null)))
      throw new Error("Retirement operation belongs to another binding");
    if (intent?.phase === "retired" || intent?.phase === "aborted") return { status: intent.phase, intent: view(intent), blockers: [] };
    const blocked = (reason:string) => ({status:"blocked" as const,intent:intent ? view(intent) : null,blockers:[reason]});
    if (historical && (input.source !== "screen" || (intent && !(packNomination ? intent.packProof : intent.sourceProof)))) throw new Error("Invalid historical registration intent");
    const inspect = (binding: RetirementBinding) => {
      if (this.repo.crossSeed.registrationOwner({clientId:binding.clientId,nativeId:binding.hash}))
        throw Error("Registration belongs to a cross-seed");
      if (withdrawnWork) return this.repo.withdrawnRegistration(withdrawnWork,binding);
      const pair = replacement && this.repo.displacement({clientId:binding.clientId,infoHash:binding.hash},replacement);
      if (!pair || !replacement) throw Error("No verified replacement");
      const current = pair.current;
      const anchorRevision = idleTorrentUseRevision(this.repo,{clientId:current.clientId,infoHash:current.infoHash});
      if (anchorRevision===null || this.repo.crossSeed.registrationOwner({clientId:current.clientId,nativeId:current.infoHash})) throw Error("Registration busy");
      const history={versionId:pair.previous.versionId,acquisitionId:pair.previous.acquisitionId,replacement};
      const engine=this.repo.engineRetirement(pair,binding,this.adapters);
      if (engine) return {...engine,history,digest:retirementDigest([engine.digest,anchorRevision])};
      const pack=inspectCanonicalTv(this.repo,pair,binding);
      return {history,digest:pack.digest,
        candidate:(snapshot:RetirementDaemonSnapshot)=>verifyPackCandidate(pack,snapshot),
        verify:(snapshot:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void)=>
          verifyTvPackRetirement(this.repo,pack,snapshot,daemon,active,this.adapters.packLibrary),
        verifyAnchor:(snapshot:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void)=>
          verifyPackAnchor(pack,snapshot,daemon,active)};
    };
    const concreteFence = createOrphanRetirementFence(this.repo, { globalMaintenanceHeld: () => { active(); return true; },
      readIdentityDigest: this.adapters.readIdentityDigest, testItem,
      ...(historical && { displacement: inspect }) });
    const fence = historical || testItem ? concreteFence : this.adapters.fence ?? concreteFence;
    const binding = findBinding(this.repo, input);
    if (!binding || (intent && (intent.bindingKey !== binding.key || intent.bindingDigest !== binding.bindingDigest)))
      return blocked("binding-or-configuration-changed");
    if (!intent && historical && this.repo.registrations.bindingOperation(binding.key))
      return blocked("existing-retirement-intent");
    let daemon: RetirementDaemon;
    if (this.adapters.daemon === null) return blocked("private-daemon-unavailable");
    try { daemon = this.adapters.daemon ?? privateRetirementDaemon(); }
    catch { return blocked("private-daemon-unavailable"); }
    if (daemon.clientId !== binding.clientId) return blocked("foreign-daemon");
    const now = () => (this.adapters.now ?? Date.now)();
    const inspectConsumers = () => { const snapshot = consumerSchema.parse(fence.inspect(binding)); consumersClear(snapshot, binding); return snapshot; };
    const originCancelled = (value: RetirementIntent) => this.repo.getJobStatus(value.jobId) === "cancelled";
    const assertIntent = (value: RetirementIntent) => {
      active(); const current = findBinding(this.repo, input);
      if (!current || current.bindingDigest !== value.bindingDigest) throw new Error("Retirement binding changed");
      const consumer = inspectConsumers();
      if (retirementDigest(consumer.revision) !== value.consumerRevision || consumer.configurationDigest !== value.configurationDigest) throw new Error("Retirement consumer/configuration revision changed");
      fence.assert(binding, value.operationId, { id: value.fenceId, generation: value.fenceGeneration }, consumer);
    };
    const qualify = async (snapshot:RetirementDaemonSnapshot):Promise<Qualification<RetirementIntent>> => {
      // An earlier build may already have sent this command. Absence is
      // reconciled by retireDaemonRecord, but its obsolete nomination must
      // never authorize a fresh send or replay against a present record.
      if (packNomination && intent) return intent.phase==="planned"
        ? {kind:"abort",reason:"Superseded retirement proof. No removal was sent."}
        : {kind:"blocked",blocker:"obsolete-retirement-proof"};
      if (intent) {
        if (testItem && intent.phase === "planned") {
          try { assertIntent(intent); } catch {
            return {kind:"abort",reason:"Test request ownership changed before dispatch."};
          }
        } else if (!historical && !testItem) assertIntent(intent);
        if (intent.phase === "planned" &&
            (intent.daemonSessionDigest !== snapshot.sessionDigest || (historical && snapshot.record?.id !== intent.daemonRecordId))) {
          return {kind:"abort",reason:"Private daemon session changed before any remove dispatch; original record and files were not changed."};
        }
        assertSameSession(intent, snapshot);
        if (originCancelled(intent)) return {kind:"blocked",blocker:"cancelled-dispatch-reconciliation-only"};
      }
      const evidence = readRetirementEvidence(this.repo, binding.key);
      let row: NonNullable<RetirementDaemonSnapshot["record"]>, sourceProof: RetirementIntent["sourceProof"], consumer: RetirementConsumerSnapshot;
      const historyCheck = historical && (() => inspect(binding));
      const seedFloor = Math.max(intent?.sourceProof?.seedSeconds ?? 0, intent?.testSeedSeconds ?? 0,
        observedSeedFloor(this.repo, binding, evidence));
      let verifyFiles: (() => Promise<boolean>) | undefined;
      if (testItem) {
        row = completeDaemonRecord(binding,snapshot);
        consumer = inspectConsumers();
      } else if (historyCheck) {
        try {
          // Check cheap use/seed gates before contacting Plex or inspecting files.
          consumer = inspectConsumers();
          if (intent) assertIntent(intent);
          const proof = historyCheck();
          row = proof.candidate(snapshot);
          verifyFiles = async () => {
            try {
              const anchorDigest = await proof.verify(snapshot,daemon,active);
              if (intent) assertIntent(intent);
              if (intent?.sourceProof && intent.sourceProof.anchorDigest !== anchorDigest) return false;
              sourceProof = { anchorDigest, seedSeconds: row.secondsSeeding };
              return true;
            } catch { active(); return false; }
          };
        } catch {
          active();
          if (intent?.phase === "planned") {
            return {kind:"abort",reason:"Registration proof no longer qualifies before dispatch; no remove was sent."};
          }
          return {kind:"blocked",blocker:"current-registration-proof-unavailable"};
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
      const obligation = historyCheck || testItem ? "minimum" : "confirmed-unregistered-orphan";
      return {
        kind:"present",obligation,verifyFiles,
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
            proofDigest: retirementDigest([evidence, snapshot, fresh, sourceProof]), consumerRevision: retirementDigest(fresh.revision), configurationDigest: fresh.configurationDigest,
            fenceId: claim.id, fenceGeneration: claim.generation, jobId: job.id, executionKey: ctx.key,
            ...(testItem && { testSeedSeconds: row.secondsSeeding }),
            ...(sourceProof && { sourceProof }),
            reason: testItem ? "Withdrawn test request met its seed minimum; record only."
              : withdrawnWork ? "Withdrawn demand and seed minimum verified; preserve all data."
              : sourceProof ? "Historical source displaced by a verified publication; files must not be deleted."
              : "Durable orphan-only record retirement intent; files must not be deleted." };
        }),
        eligible:value => {
          try { assertIntent(value); }
          catch (error) { active(); if (historical) return false; throw error; }
          return !originCancelled(value);
        },
        verify:async value => {
          if (!historyCheck) { assertIntent(value); return true; }
          try {
            assertIntent(value);
            const anchor = await historyCheck().verify(snapshot,daemon,active);
            assertIntent(value);
            return anchor === value.sourceProof!.anchorDigest && !originCancelled(value);
          } catch { active(); return false; }
        },
        validateCandidate:historyCheck ? async (value,fresh) => {
          const proof = historyCheck();
          proof.candidate(fresh);
          if (await proof.verifyAnchor(fresh,daemon,active) !== value.sourceProof!.anchorDigest)
            throw new Error("Registration changed immediately before dispatch");
        } : undefined,
      };
    };
    const result = await retireDaemonRecord(daemon,binding,{
      prior:intent,active,qualify,now,checkpoint:this.adapters.afterCheckpoint,
      includeFiles:historical,
      beforeRead:async () => {
        if (intent?.phase === "planned" && originCancelled(intent))
          return "Origin execution cancelled before any remove dispatch.";
        if (!historical) await verifyStewardshipDirectory(this.repo,binding);
      },
      checkSession(value,after) {
        if (!historical || after.record) assertSameSession(value,after);
      },
      advance:(value,phase,reason,proof) => this.repo.registrations.advance(maintenanceContract,value,phase,
        new Date(now()).toISOString(),reason,proof,() => {
          active();
          if (phase === "dispatching" || (!historical && !testItem)) assertIntent(value);
          if (phase === "dispatching" && originCancelled(value)) throw new Error("Dispatch origin cancelled");
        }),
    });
    return {status:result.status,intent:result.intent ? view(result.intent) : null,blockers:result.blockers};
  }
}
