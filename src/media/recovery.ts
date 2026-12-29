import path from "node:path";
import type { RecoveryStore } from "@podible/lifecycle/recoveries";
import type { LibraryStore } from "../db/library-store";
import type { SettingsStore } from "../db/settings-store";
import type { AdmissionCommand } from "../db/lifecycle/admission";
import type { ContentLossRepo } from "./content-loss";
import { recoveryPolicies, type RecoverySettings, type RecoveryViews } from "./recovery-policy";
import type { RecoveryReadInput, readRecoveryInventory } from "./recovery-query";
import type { RetentionRepo } from "./retention-repo";
import { recoveryPerformance } from "../library/audio-editions";
import { linkedFamilies, type FamilyRegistration } from "./formats";
import { familyIdentity, type FamilyIdentity } from "@podible/application/formats";
import type { LibraryViewEntry } from "./library-view";
import {
  observeRecoveryMount, observeRecoveryView, recoveryDigest, repairRecoveryView,
  type RecoveryMount, type RecoveryView,
} from "./recovery-filesystem";
import {
  recoveryInventoryParamsSchema, recoveryOperationParamsSchema,
  recoveryOperationSchema, recoveryPreviewParamsSchema,
  recoveryRecoverParamsSchema, recoveryResultSchema,
  type RecoveryTarget, type RecoveryResource, type RecoveryResult,
} from "./recovery-types";
import { z } from "zod";

type File = { id: string; relativePath: string; sizeBytes: number };
type Snapshot = {
  resource: RecoveryResource; mount?: RecoveryMount; view: RecoveryView; entries: LibraryViewEntry[];
  policy?: typeof recoveryPolicies[FamilyRegistration["adapter"]];
  commands: AdmissionCommand[]; fence: string; files: File[];
  observation?: ReturnType<ContentLossRepo["plan"]>["event"];
};
const keyString = (key: RecoveryTarget) => `${key.namespace}:${key.id}`;
const reason = (code: string, message: string) => ({ code, message });

type RecoverySources = Parameters<typeof recoveryPerformance>[0]
  & Pick<LibraryStore, "transaction" | "schedule" | "admit" | "getJobStatus">
  & Pick<SettingsStore, "getJsonState"> & RecoveryViews & {
    readSettings(): RecoverySettings | null;
    readRecoveryInventory(input: RecoveryReadInput): ReturnType<typeof readRecoveryInventory>;
    recoveryCommands: Pick<RecoveryStore, "operation" | "bind" | "receipt" | "record">;
    contentLoss: Pick<ContentLossRepo, "inventory" | "plan" | "authorize" | "invalidate">;
    retention: Pick<RetentionRepo, "get">;
  };

function recoverySettings(settings: RecoverySettings | null) {
  const roots = ({ managedRoot, plexViewPath }: RecoverySettings["movies"]) => ({ managedRoot, plexViewPath });
  return settings && { libraryRoot: settings.libraryRoot, movies: roots(settings.movies), tv: roots(settings.tv) };
}

export class RecoveryService {
  private readonly registrations: readonly FamilyIdentity[];
  private readonly contentRoot;

  constructor(private readonly repo: RecoverySources, services?: { registrations: readonly FamilyRegistration[]; storage?: { contentRoot: string }; lifecycle?: readonly {identity:FamilyIdentity}[] },
    identities?: readonly FamilyIdentity[]) {
    this.registrations = identities ?? [
      ...(services?.registrations ?? linkedFamilies.descriptors).map(familyIdentity),
      ...services?.lifecycle?.map(entry=>entry.identity) ?? [],
    ];
    this.contentRoot = services?.storage?.contentRoot ?? "";
  }

  // Background observations only cover confirmed loss of an active object.
  // An empty target or a missing view alone never triggers another search.
  recoverMissing(key:RecoveryTarget) {
    const {resource}=this.inspect(key);
    if (resource.canonical.state!=="missing" || resource.action!=="queue-acquisition") return;
    return this.recover({operationId:crypto.randomUUID(),targets:[
      {key,action:resource.action,expectedRevision:resource.revision},
    ]});
  }

  inventory(input: z.input<typeof recoveryInventoryParamsSchema>) {
    const params = recoveryInventoryParamsSchema.parse(input);
    const { targetIds: page, hasMore } = this.repo.readRecoveryInventory(params);
    return { resources: page.map((id) => this.inspect({ namespace: params.namespace, id: String(id) }).resource),
      nextAfterTargetId: hasMore ? page.at(-1)! : null };
  }

  preview(input: z.input<typeof recoveryPreviewParamsSchema>) {
    const params = recoveryPreviewParamsSchema.parse(input);
    return { resources: params.targets.map((key) => this.inspect(key).resource) };
  }

  /** Read back the submitted command, not a new preview or an authorization to skip its fences. */
  operation(input: z.input<typeof recoveryOperationParamsSchema>): z.output<typeof recoveryOperationSchema> {
    const { operationId: requested } = recoveryOperationParamsSchema.parse(input);
    return recoveryOperationSchema.parse(this.repo.recoveryCommands.operation(requested));
  }

  recover(input: z.input<typeof recoveryRecoverParamsSchema>) {
    const params = recoveryRecoverParamsSchema.parse(input);
    const { operationId } = params;
    const store = this.repo.recoveryCommands;
    // Do not bind a new command to an unresolved family. On replay,
    // the exact stored batch and receipts take precedence over today's library.
    const prepared = store.operation(operationId).status === "not-found"
      ? params.targets.map(({key}) => this.inspect(key)) : undefined;
    if (prepared?.some(snapshot => !snapshot.policy)) {
      const results = prepared.map(({resource:{key, revision}}):RecoveryResult => ({
        key, revision, status:"blocked", jobIds:[],
        reasons:[reason("inventory-unverified","Cannot verify every target in this recovery batch.")],
      }));
      return {operationId,results};
    }
    const accepted = this.repo.transaction(() => store.bind(params));
    const results = params.targets.map((command,index): RecoveryResult => {
      // New batches already have a preview. For retries, skip inspection of completed targets.
      if (accepted && !prepared) {
        const saved = store.receipt(operationId, command);
        if (saved) return recoveryResultSchema.parse(saved);
      }
      const fresh = prepared?.[index] ?? this.inspect(command.key);
      const { key, revision, action, reasons } = fresh.resource;
      const blocked = (...reasons: RecoveryResult["reasons"]): RecoveryResult =>
        ({ key, revision, status: "blocked", jobIds: [], reasons });
      if (!accepted) return blocked(reason("operation-conflict", "Operation ID is already bound to a different exact batch. Preview and use a new ID."));
      return this.repo.transaction(() => {
        const saved = store.receipt(operationId, command);
        if (saved) return recoveryResultSchema.parse(saved);
        if (revision !== command.expectedRevision)
          return blocked(reason("stale-revision", "Recovery evidence or intent changed. Preview again; no action was taken."), ...reasons);
        if (action === "blocked") return blocked(...reasons);
        if (action === "none") {
          const result = { key, revision, status: "unchanged", jobIds: [], reasons } satisfies RecoveryResult;
          store.record(operationId, result);
          return result;
        }
        if (action !== command.action)
          return blocked(reason("action-mismatch", "Command does not match the current preview action; no fallback/download was attempted."));
        // The transaction already holds the immediate writer before filesystem effects.
        // Full inventory/rendering is outside the writer. This fence is target-scoped,
        // <=20 exact canonical/view paths, and does not hash media or call the network.
        if (this.quickFence(fresh) !== fresh.fence)
          return blocked(reason("stale-revision", "Targeted recovery fence changed; no action was taken."));
        if (!fresh.observation || this.repo.contentLoss.authorize(fresh.observation,
          "recovery:"+operationId+":"+recoveryDigest(key),()=>{
            if (command.action!=="repair-view") throw Error("Unexpected repair effect");
            repairRecoveryView(fresh.mount!,fresh.entries,fresh.view);
          }) !== command.action) throw Error("Recovery grant changed");
        const jobIds: number[] = [];
        const acquisitionIds: string[] = [];
        const missingSelected = fresh.resource.canonical.files.filter(file => file.selected && file.presence === "missing").map(file => file.id);
        if (command.action === "queue-acquisition" && missingSelected.length) {
          this.repo.contentLoss.invalidate(key, fresh.resource.targetRevision, missingSelected, operationId, this.registrations);
          const projection = fresh.policy!.projection;
          if (projection) jobIds.push(this.repo.schedule({
            type: projection.reconcile, maxAttempts: 3,
            idempotencyKey: `recovery-view:${operationId}:${keyString(key)}`,
          }).id);
        }
        if (command.action === "queue-acquisition") {
          if (!fresh.commands.length) throw Error("Missing recovery demand");
          for (const [index,input] of fresh.commands.entries()) {
            const queued = this.repo.admit({...input,
              commandId:"recovery:"+operationId+":"+recoveryDigest(command.key)+":"+index}).all;
            if (!queued.length) throw Error("Recovery admission produced no acquisition");
            acquisitionIds.push(...queued.map(row => row.acquisition.id));
          }
        }
        const mount = observeRecoveryMount(this.repo,fresh.mount!.root,fresh.policy!.mount);
        if (mount.state!=="verified" || JSON.stringify(mount.evidence)!==JSON.stringify(fresh.mount!.evidence))
          throw Error("Recovery mount changed before acknowledgement");
        const result = {
          key, revision, jobIds, acquisitionIds, status: action === "repair-view" ? "repaired" : "queued",
          reasons: [reason(command.action === "repair-view" ? "view-repaired" : "acquisition-queued",
            command.action === "repair-view" ? "Missing declarative links repaired using surviving selected owned content; Plex indexing was not verified."
              : "Existing requests were kept. Recovery was scheduled without starting a download.")],
        } satisfies RecoveryResult;
        store.record(operationId, result);
        return result;
      });
    });
    return { operationId, results };
  }

  private facts(key:RecoveryTarget, fence=false) {
    const inventory = this.repo.contentLoss.inventory(key,this.registrations);
    const {projection} = recoveryPolicies[inventory.adapter];
    const settings = recoverySettings(this.repo.readSettings());
    const target = projection && {namespace:projection.namespace,id:key.id};
    const database = target ? this.repo.readRecoveryInventory({namespace:target.namespace,targetId:Number(target.id),fence}).snapshot : null;
    if (target && !database) throw Error("Missing publication evidence");
    const intent = target ? this.repo.retention.get(target) : null;
    const jobs = (database?.acquisitions ?? []).map(a=>({
      id:Number(a.id),jobId:a.job_id ? Number(a.job_id) : null,
      status:a.job_id ? this.repo.getJobStatus(Number(a.job_id)) ?? undefined : undefined,
    }));
    return {settings,inventory,database,intent,jobs};
  }

  private mount({inventory,settings}:ReturnType<RecoveryService["facts"]>) {
    const policy = recoveryPolicies[inventory.adapter];
    return observeRecoveryMount(this.repo,policy.root(settings,this.contentRoot),policy.mount);
  }

  private fence(facts:ReturnType<RecoveryService["facts"]>, mount:RecoveryMount, files:File[], view:RecoveryView) {
    const policy = recoveryPolicies[facts.inventory.adapter];
    const observations = files.map(file => policy.observe(mount,file));
    return { observations, digest: JSON.stringify([facts,mount.evidence,observations,view.fence]) };
  }

  private quickFence({resource:{key},files,entries,view}:Snapshot) {
    const facts = this.facts(key,true);
    const mount = this.mount(facts);
    const current = view.fence ? observeRecoveryView(mount,entries,view) : view;
    return this.fence(facts,mount,files,current).digest;
  }

  private inspect(key: RecoveryTarget): Snapshot {
    const resource:RecoveryResource = {
      key,title:keyString(key),revision:"0".repeat(64),targetRevision:null,intentRevision:null,
      desiredPresence:"unknown", requestIds:[],mount:{state:"unavailable",contentId:null,reason:"Unknown storage"},
      canonical:{state:"unknown",files:[]},view:{state:"unknown",files:[]},activeAcquisitions:[],action:"blocked",reasons:[],
    };
    const snapshot:Snapshot = {resource,entries:[],commands:[],files:[],fence:"",view:{state:"not-selected",files:[],evidence:null}};
    const block = (code:string,message:string)=>resource.reasons.push(reason(code,message));
    try {
      const facts = this.facts(key);
      const {inventory,database,settings,intent,jobs} = facts;
      const policy = snapshot.policy = recoveryPolicies[inventory.adapter];
      const {projection} = policy;
      const mount = snapshot.mount = this.mount(facts);
      resource.mount = {state:mount.state,contentId:mount.contentId,reason:mount.reason};
      if (mount.state!=="verified") block("mount-unavailable",mount.reason);
      if (!settings) block("settings-unavailable","Stored storage configuration is absent; recovery never creates defaults.");
      const selected = new Set(inventory.files.map(f=>f.id));
      if (database && projection) {
        if (database.overflow) { block("inventory-limit","Target exceeds bounded preview budget."); throw new InspectionBlocked(); }
        if (!database.target || !database.entry) { block("not-found","Owned target not found."); throw new InspectionBlocked(); }
        resource.targetRevision = Number(database.target.revision);
        resource.intentRevision = intent?.revision ?? null;
        resource.desiredPresence = intent?.desiredPresence ?? "unknown";
        resource.requestIds = database.requests.map(r=>({namespace:projection.requests,id:String(r.id),active:r.withdrawn_at===null}));
        resource.activeAcquisitions = jobs.flatMap(({id,jobId,status},i)=>
          (status ? ["queued","running"].includes(status) : !database.acquisitions[i]!.finished_at)
            ? [{id,jobId,status:status ?? "unknown"}] : []);
        // Keep the catalog title even when an invalid view root blocks inspection.
        const { movies, tv } = this.repo;
        const target = projection.describe({ movies, tv }, Number(key.id), database);
        resource.title = target.title;
        snapshot.entries = target.entries(mount,settings);
        snapshot.files = database.files.map(f=>({id:String(f.id),relativePath:String(f.relative_path),sizeBytes:Number(f.size_bytes)}));
        const paths = new Set(snapshot.entries.map(e=>path.relative(mount.contentRoot,e.contentPath)));
        if (paths.size!==selected.size || inventory.files.some(f=>!paths.has(f.path))) throw Error("Incomplete view membership");
        snapshot.view = observeRecoveryView(mount,snapshot.entries);
      } else {
        if (!selected.size) block("not-selected","No selected object to inspect.");
        resource.desiredPresence = inventory.claims.length ? "present" : "unknown";
        snapshot.files = [...new Map(inventory.files.map(f=>{
          const relativePath = path.relative(mount.contentRoot,f.path);
          if (!path.isAbsolute(f.path) || path.join(mount.contentRoot,relativePath)!==f.path) throw Error("Invalid inventory path");
          return [f.id,{id:f.id,relativePath,sizeBytes:f.sizeBytes}];
        })).values()];
      }
      const {entries,files,view} = snapshot;
      resource.view = {state:view.state,files:view.files};
      if (inventory.members.some(m=>m.suspended)) resource.desiredPresence = "evicted";
      if (resource.desiredPresence==="unknown") block("intent-unknown","No retained desired presence.");
      if (resource.desiredPresence==="evicted") block("intentional-eviction","Explicit re-request required.");
      if (!inventory.claims.length || (projection && !resource.requestIds.some(r=>r.active)))
        block("no-active-requests","No active requests.");
      if (database?.publications.length || inventory.members.some(m=>m.pending)) block("active-publication","A publication is pending.");
      if (resource.activeAcquisitions.length || inventory.members.some(m=>m.busy)) block("active-acquisition","An acquisition owns this target.");
      const {observations,digest} = this.fence(facts,mount,files,view);
      snapshot.fence = digest;
      const observed = resource.canonical.files = files.map((file,i)=>({...file,presence:observations[i]!.presence,
        selected:selected.has(policy.inventoryId(file.id))}));
      const missing = observed.filter(f=>f.selected && f.presence==="missing").map(f=>f.id);
      if (observed.filter(f=>f.selected).length!==selected.size) throw Error("Missing inventory links");
      const unknown = observed.some(f=>f.presence==="unknown");
      resource.canonical.state = mount.state!=="verified" || unknown ? "unknown" : !selected.size ? "not-selected" : missing.length ? "missing" : "present";
      if (unknown) block("canonical-unverified","Canonical paths, types, sizes or ownership cannot be verified.");
      if (["conflict","unknown"].includes(view.state)) block("view-unverified","View ownership is unknown or conflicting.");
      if (missing.length && projection && database && !projection.ownsSelection(database))
        block("loss-invalidation-blocked","A reused selection cannot invalidate its source.");
      if (!resource.reasons.length) {
        try {
          const {needed,event,action} = this.repo.contentLoss.plan(inventory,missing,{
            target:keyString(key),revision:recoveryDigest(snapshot.fence),content:resource.canonical.state,
            view:view.state,mount:mount.state,wanted:!!inventory.claims.length,blocked:false,
          });
          snapshot.observation = event;
          resource.action = action;
          if (needed.length) snapshot.commands = policy.encode(key,inventory,needed,
            (bookId, policyKey) => recoveryPerformance(this.repo, bookId, policyKey));
        } catch { block("loss-invalidation-blocked","Selection, ownership or demand cannot be proven."); }
      }
      if (!missing.length && snapshot.commands.length && observed.some(f=>!f.selected && f.presence==="present"))
        block("unsupported-repair","Surviving unselected files require verification before reacquisition.");
      if (!resource.reasons.length) {
        if (resource.action!=="none" && (files.length>20 || entries.length>20 || jobs.length>20 ||
            (database?.links.length ?? 0)>20 || (database?.versions.length ?? 0)>20 || snapshot.commands.length>20 || inventory.files.length>20 ||
            inventory.members.length>20 || new Set(inventory.claims.map(c=>c.id)).size>20 ||
            Buffer.byteLength(JSON.stringify([database,inventory]))>65536 ||
            (resource.action==="repair-view" && view.update && Buffer.byteLength(view.update)>65536))) {
          block("mutation-limit","Recovery exceeds the short-fence budget.");
          resource.action="blocked";
        }
        if (resource.action==="none") block("no-recovery-needed","No confirmed actionable loss.");
        else if (resource.action!=="blocked" && this.quickFence(snapshot)!==snapshot.fence) {
          resource.action="blocked";
          resource.canonical.state="unknown"; resource.view.state="unknown";
          block("stale-observation","Evidence changed during inspection.");
        }
      }
    } catch (error) {
      resource.action="blocked";
      if (!(error instanceof InspectionBlocked)) block("inventory-unverified","Incomplete or unsupported inventory. No absence inferred.");
    }
    if (resource.reasons.length && resource.action!=="none") resource.action="blocked";
    resource.revision = recoveryDigest([resource,snapshot.fence,snapshot.commands,snapshot.view.evidence]);
    return snapshot;
  }
}

class InspectionBlocked extends Error {}
