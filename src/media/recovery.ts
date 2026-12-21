import path from "node:path";
import type { RecoveryStore } from "@podible/lifecycle/recoveries";
import type { JobStore } from "../db/job-store";
import type { SyncTransactionCallback } from "../db-transaction";
import type { SettingsStore } from "../db/settings-store";
import { movieViewEntries } from "../movies/publication";
import type { AdmissionCommand } from "../db/lifecycle/admission";
import type { ContentLossRepo, LossInventory } from "./content-loss";
import type { RecoveryReadInput, readRecoveryInventory } from "./recovery-query";
import type { RetentionRepo } from "./retention-repo";
import { recoveryPerformance } from "../library/audio-editions";
import { familyFor } from "./item-family";
import { tvRoots, tvViewEntries } from "../tv/publication";
import { publicationRepair } from "@podible/engine/activation";
import type { LibraryViewEntry } from "./library-view";
import {
  observeFinalizedFile, observeRecoveryMount, observeRecoveryView, readMountPin, recoveryDigest, recoveryViewFence, repairRecoveryView,
  type RecoveryMount, type RecoveryView,
} from "./recovery-filesystem";
import { observeVideoFile } from "./video-storage";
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
  commands: AdmissionCommand[]; fence: string; files: File[];
};
const keyString = (key: RecoveryTarget) => `${key.namespace}:${key.id}`;
const reason = (code: string, message: string) => ({ code, message });

type VideoRoots = { managedRoot: string; plexViewPath: string };
type RecoverySources = Parameters<typeof recoveryPerformance>[0]
  & Pick<JobStore, "transaction" | "createJob" | "admit" | "getJobStatus">
  & Pick<SettingsStore, "getJsonState"> & {
    readSettings(): { libraryRoot: string; movies: VideoRoots; tv: VideoRoots } | null;
    readRecoveryInventory(input: RecoveryReadInput): ReturnType<typeof readRecoveryInventory>;
    recoveryCommands: Pick<RecoveryStore, "operation" | "bind" | "receipt" | "record">;
    contentLoss: Pick<ContentLossRepo, "inventory" | "plan" | "invalidate">;
    retention: Pick<RetentionRepo, "get">;
    movies: Pick<Parameters<typeof movieViewEntries>[0], "target" | "movie" | "version">;
    tv: Parameters<typeof tvViewEntries>[0];
  };

function bindRecovery(source: RecoverySources) {
  const { movies, tv, contentLoss, recoveryCommands, retention } = source;
  const roots = ({ managedRoot, plexViewPath }: VideoRoots) => ({ managedRoot, plexViewPath });
  return {
    readSettings() {
      const settings = source.readSettings();
      return settings && { libraryRoot: settings.libraryRoot, movies: roots(settings.movies), tv: roots(settings.tv) };
    },
    mountPin: (root: string) => readMountPin(source, root),
    readRecoveryInventory: (input: RecoveryReadInput) => source.readRecoveryInventory(input),
    getJobStatus: source.getJobStatus.bind(source),
    intent: retention.get.bind(retention),
    performance: (bookId: number, key: string) => recoveryPerformance({
      latestDiscovery: source.latestDiscovery.bind(source), discoveryDecision: source.discoveryDecision.bind(source),
    }, bookId, key),
    movies: { target: movies.target.bind(movies), movie: movies.movie.bind(movies), version: movies.version.bind(movies) },
    tv: { publicationViewRows: tv.publicationViewRows.bind(tv) },
    contentLoss: {
      inventory: contentLoss.inventory.bind(contentLoss), plan: contentLoss.plan.bind(contentLoss),
      invalidate: contentLoss.invalidate.bind(contentLoss),
    },
    recoveryCommands: {
      operation: recoveryCommands.operation.bind(recoveryCommands), bind: recoveryCommands.bind.bind(recoveryCommands),
      receipt: recoveryCommands.receipt.bind(recoveryCommands), record: recoveryCommands.record.bind(recoveryCommands),
    },
    transaction: <T>(work: SyncTransactionCallback<T>) => source.transaction(work),
    reconcile: (type: "movie_reconcile" | "tv_reconcile", idempotencyKey: string) =>
      source.createJob({ type, idempotencyKey, maxAttempts: 3 }).id,
    admit: (command: AdmissionCommand) => source.admit(command).all.map(row => row.acquisition.jobId),
  };
}

export class RecoveryService {
  private readonly repo;
  private readonly families;
  private readonly contentRoot;

  constructor(source: RecoverySources, services?: { families: readonly { family: string }[]; storage?: { contentRoot: string } }) {
    this.repo = bindRecovery(source);
    this.families = services?.families.map(({ family }) => ({ family }));
    this.contentRoot = services?.storage?.contentRoot ?? "";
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
    const accepted = this.repo.transaction(() => store.bind(params));
    const results = params.targets.map((command): RecoveryResult => {
      if (accepted === true) {
        const saved = store.receipt(operationId, command);
        if (saved) return recoveryResultSchema.parse(saved);
      }
      const current = this.inspect(command.key);
      const blocked = (code: string, message: string): RecoveryResult => ({
        key: command.key, status: "blocked", revision: current.resource.revision, jobIds: [], reasons: [reason(code, message)],
      });
      if (accepted !== true) return accepted === "limit"
        ? blocked("operation-budget", "Durable recovery operation budget is full. Existing operations remain retryable; receipts are never silently forgotten.")
        : blocked("operation-conflict", "Operation ID is already bound to a different exact batch. Preview and use a new ID.");
      return this.repo.transaction(() => {
        const saved = store.receipt(operationId, command);
        if (saved) return recoveryResultSchema.parse(saved);
        const fresh = current;
        if (fresh.resource.revision !== command.expectedRevision)
          return { ...blocked("stale-revision", "Recovery evidence or intent changed. Preview again; no action was taken."),
            reasons: [reason("stale-revision", "Recovery evidence or intent changed. Preview again; no action was taken."), ...fresh.resource.reasons] };
        if (fresh.resource.action === "blocked") return { ...blocked("blocked", "Recovery is blocked."), reasons: fresh.resource.reasons };
        if (fresh.resource.action === "none") {
          const result = { key: command.key, status: "unchanged", revision: fresh.resource.revision, jobIds: [], reasons: fresh.resource.reasons } satisfies RecoveryResult;
          store.record(operationId, result);
          return result;
        }
        if (fresh.resource.action !== command.action)
          return blocked("action-mismatch", "Command does not match the current preview action; no fallback/download was attempted.");
        // The transaction already holds the immediate writer before filesystem effects.
        // Full inventory/rendering is outside the writer. This fence is target-scoped,
        // <=20 exact canonical/view paths, and does not hash media or call the network.
        if (this.quickFence(fresh) !== fresh.fence)
          return blocked("stale-revision", "Targeted recovery fence changed; no action was taken.");
        const jobIds: number[] = [];
        const missingSelected = fresh.resource.canonical.files.filter(file => file.selected && file.presence === "missing").map(file => file.id);
        if (command.action === "queue-acquisition" && missingSelected.length) {
          this.repo.contentLoss.invalidate(command.key, fresh.resource.targetRevision, missingSelected, params.operationId);
          if (command.key.namespace!=="item") jobIds.push(this.repo.reconcile(
            command.key.namespace === "movie-target" ? "movie_reconcile" : "tv_reconcile",
            `recovery-view:${params.operationId}:${keyString(command.key)}`,
          ));
        }
        if (command.action === "repair-view") {
          repairRecoveryView(fresh.mount!,fresh.entries,fresh.view);
        } else {
          if (!fresh.commands.length) throw Error("Missing recovery demand");
          for (const [index,input] of fresh.commands.entries()) {
            const queued = this.repo.admit({...input,commandId:"recovery:"+operationId+":"+recoveryDigest(command.key)+":"+index});
            if (!queued.length) throw Error("Recovery admission produced no job");
            jobIds.push(...queued);
          }
        }
        const kind = command.key.namespace==="item" ? "objects" : command.key.namespace==="movie-target" ? "movies" : "tv";
        const mount = observeRecoveryMount({ mountPin: this.repo.mountPin },fresh.mount!.root,kind);
        if (mount.state!=="verified" || JSON.stringify(mount.evidence)!==JSON.stringify(fresh.mount!.evidence))
          throw Error("Recovery mount changed before acknowledgement");
        const result = {
          key: command.key, status: command.action === "repair-view" ? "repaired" : "queued", revision: fresh.resource.revision, jobIds,
          reasons: [reason(command.action === "repair-view" ? "view-repaired" : "acquisition-queued",
            command.action === "repair-view" ? "Missing declarative links repaired using surviving selected owned content; Plex indexing was not verified."
              : "Existing requests retained; recovery acquisition and job command committed together. No network/download was performed by this command.")],
        } satisfies RecoveryResult;
        store.record(operationId, result);
        return result;
      });
    });
    return { operationId: params.operationId, results };
  }

  private facts(key:RecoveryTarget, fence=false) {
    const settings = this.repo.readSettings();
    const inventory = this.repo.contentLoss.inventory(key);
    const database = key.namespace==="item" ? null :
      this.repo.readRecoveryInventory({namespace:key.namespace,targetId:Number(key.id),fence}).snapshot!;
    const intent = key.namespace==="item" ? null : this.repo.intent(key);
    const jobs = (database?.acquisitions ?? []).map(a=>({
      id:Number(a.id),jobId:a.job_id ? Number(a.job_id) : null,
      status:a.job_id ? this.repo.getJobStatus(Number(a.job_id)) ?? undefined : undefined,
    }));
    return {settings,inventory,database,intent,jobs};
  }

  private mount(key:RecoveryTarget,{inventory,settings}:ReturnType<RecoveryService["facts"]>) {
    const pins = { mountPin: this.repo.mountPin };
    if (key.namespace!=="item") {
      const kind = key.namespace==="movie-target" ? "movies" : "tv";
      return observeRecoveryMount(pins,settings?.[kind].managedRoot ?? "",kind);
    }
    const first = inventory.members[0];
    if (!first || inventory.members.some(m=>m.work!==first.work)) throw Error("Unknown recovery item");
    if (first.family==="books")
      return observeRecoveryMount(pins,settings ? path.join(settings.libraryRoot,".podible","content") : "","objects");
    familyFor(this.families,first.family);
    return observeRecoveryMount(pins,this.contentRoot,"objects");
  }

  // Encode only the approved missing items. Admission still owns deduplication,
  // season partitioning, reservation and job creation.
  private commands(key:RecoveryTarget,{members,claims}:LossInventory, needed:LossInventory["members"]):AdmissionCommand[] {
    if (!needed.length) return [];
    if (key.namespace==="movie-target") return [{kind:"movie",targetId:Number(key.id),reason:"recovery"}];
    if (key.namespace==="tv-target") {
      const batches = new Map<number,number[]>();
      for (const {item,episode} of needed) {
        const claim = claims.find(c=>c.item===item && /^tv:[1-9]\d*$/.test(c.id));
        if (!claim || !episode) throw Error("Missing request membership");
        const id = Number(claim.id.slice(3));
        const batch = batches.get(id) ?? [];
        batch.push(episode);
        batches.set(id,batch);
      }
      return [...batches].map(([requestId,episodes])=>({kind:"tv",requestId,episodes,seasons:true,reason:"recovery"}));
    }
    const first = members[0]!;
    if (first.family==="books") {
      const bookId = Number(first.work.slice(5)), format = first.format;
      const base = format+":"+bookId;
      const specific = members.find(m=>m.item!==base);
      if (!Number.isSafeInteger(bookId) || first.work!=="book:"+bookId || (format!=="audio" && format!=="ebook") ||
          !members.some(m=>m.item===base) || members.length>2 ||
          (specific && (format!=="audio" || specific.item!==base+":"+specific.policy))) throw Error("Unknown book policy");
      const performance = specific && this.repo.performance(bookId,specific.policy);
      return [{kind:"book",bookId,formats:[format],performance}];
    }
    const claim = claims.find(c=>c.item===key.id);
    if (!claim?.user || members.some(m=>!claims.some(c=>c.id===claim.id && c.item===m.item)))
      throw Error("Incomplete request");
    return [{kind:"items",requestId:claim.id,userId:claim.user,reason:"initial"}];
  }

  private observe(key:RecoveryTarget,mount:RecoveryMount,files:File[]) {
    return files.map(file=>key.namespace==="item" ? observeFinalizedFile(mount,file) : observeVideoFile(mount,file));
  }

  private quickFence(snapshot:Snapshot) {
    const {resource:{key},files,entries} = snapshot;
    const facts = this.facts(key,true);
    const mount = this.mount(key,facts);
    const observed = this.observe(key,mount,files);
    return JSON.stringify([facts,mount.evidence,observed,key.namespace==="item" ? null : recoveryViewFence(mount,entries)]);
  }

  private inspect(key: RecoveryTarget): Snapshot {
    const resource:RecoveryResource = {
      key,title:keyString(key),revision:"0".repeat(64),targetRevision:null,intentRevision:null,
      desiredPresence:"unknown", requestIds:[],mount:{state:"unavailable",contentId:null,reason:"Unknown storage"},
      canonical:{state:"unknown",files:[]},view:{state:"unknown",files:[]},activeAcquisitions:[],action:"blocked",reasons:[],
    };
    const snapshot:Snapshot = {resource,entries:[],commands:[],files:[],fence:"",view:{state:"not-selected",files:[],evidence:null,manifest:null}};
    const block = (code:string,message:string)=>resource.reasons.push(reason(code,message));
    try {
      const facts = this.facts(key);
      const {inventory,database,settings,intent,jobs} = facts;
      const mount = snapshot.mount = this.mount(key,facts);
      resource.mount = {state:mount.state,contentId:mount.contentId,reason:mount.reason};
      if (mount.state!=="verified") block("mount-unavailable",mount.reason);
      if (!settings) block("settings-unavailable","Stored storage configuration is absent; recovery never creates defaults.");
      const selected = new Set(inventory.files.map(f=>f.id));
      if (database) {
        if (database.overflow) { block("inventory-limit","Target exceeds bounded preview budget."); throw new InspectionBlocked(); }
        if (!database.target || !database.entry) { block("not-found","Owned target not found."); throw new InspectionBlocked(); }
        const movie = key.namespace==="movie-target", id = Number(key.id);
        resource.targetRevision = Number(database.target.revision);
        resource.intentRevision = intent?.revision ?? null;
        resource.desiredPresence = intent?.desiredPresence ?? "unknown";
        resource.requestIds = database.requests.map(r=>({namespace:movie ? "movie-request" : "tv-request",id:String(r.id),active:r.withdrawn_at===null}));
        if (!intent) block("intent-unknown","No retained desired presence.");
        else if (intent.desiredPresence==="evicted") block("intentional-eviction","Explicit re-request required.");
        if (!resource.requestIds.some(r=>r.active)) block("no-active-requests","No active requests.");
        resource.activeAcquisitions = jobs.flatMap(({id,jobId,status},i)=>
          (status ? ["queued","running"].includes(status) : !database.acquisitions[i]!.finished_at)
            ? [{id,jobId,status:status ?? "unknown"}] : []);
        if (database.publications.length) block("active-publication","A publication is pending.");
        if (movie) {
          const target = this.repo.movies.target(id)!;
          resource.title = this.repo.movies.movie(target.movie_id)!.title;
          snapshot.entries = movieViewEntries({ ...this.repo.movies, targets: () => [target], publications: () => [] }, {
            contentRoot:mount.contentRoot,viewRoot:mount.viewRoot,serverViewRoot:settings?.movies.plexViewPath ?? "",
          });
        } else {
          resource.title = JSON.parse(String(database.entry.metadata_json)).title;
          snapshot.entries = tvViewEntries(this.repo.tv,tvRoots(mount.root,settings?.tv.plexViewPath ?? ""),{targetId:id,includeStaged:false});
        }
        snapshot.files = database.files.map(f=>({id:String(f.id),relativePath:String(f.relative_path),sizeBytes:Number(f.size_bytes)}));
        const paths = new Set(snapshot.entries.map(e=>path.relative(mount.contentRoot,e.contentPath)));
        if (paths.size!==selected.size || inventory.files.some(f=>!paths.has(f.path))) throw Error("Incomplete view membership");
        snapshot.view = observeRecoveryView(mount,snapshot.entries);
      } else {
        if (!selected.size) block("not-selected","No selected object to inspect.");
        if (!inventory.claims.length) block("no-active-requests","No active requests.");
        if (inventory.members.some(m=>m.suspended)) block("intentional-eviction","Explicit re-request required.");
        resource.desiredPresence = inventory.members.some(m=>m.suspended) ? "evicted" : inventory.claims.length ? "present" : "unknown";
        snapshot.files = [...new Map(inventory.files.map(f=>{
          const relativePath = path.relative(mount.contentRoot,f.path);
          if (!path.isAbsolute(f.path) || path.join(mount.contentRoot,relativePath)!==f.path) throw Error("Invalid inventory path");
          return [f.id,{id:f.id,relativePath,sizeBytes:f.sizeBytes}];
        })).values()];
      }
      const {entries,files,view} = snapshot;
      resource.view = {state:view.state,files:view.files};
      if (resource.activeAcquisitions.length || inventory.members.some(m=>m.busy)) block("active-acquisition","An acquisition owns this target.");
      const observations = this.observe(key,mount,files);
      const observed = resource.canonical.files = files.map((file,i)=>({...file,presence:observations[i]!.presence,
        selected:selected.has(database ? "managed:"+file.id : file.id)}));
      const missing = observed.filter(f=>f.selected && f.presence==="missing").map(f=>f.id);
      if (observed.filter(f=>f.selected).length!==selected.size) throw Error("Missing inventory links");
      const unknown = observed.some(f=>f.presence==="unknown");
      resource.canonical.state = mount.state!=="verified" || unknown ? "unknown" : !selected.size ? "not-selected" : missing.length ? "missing" : "present";
      if (unknown) block("canonical-unverified","Canonical paths, types, sizes or ownership cannot be verified.");
      if (["conflict","unknown"].includes(view.state)) block("view-unverified","View ownership is unknown or conflicting.");
      snapshot.fence = JSON.stringify([facts,mount.evidence,observations,database ? recoveryViewFence(mount,entries) : null]);
      if (missing.length && key.namespace==="movie-target" && !database!.versions.some(v=>
          v.id===database!.target!.active_version_id && database!.acquisitions.some(a=>a.id===v.acquisition_id)))
        block("loss-invalidation-blocked","A reused selection cannot invalidate its source.");
      if (!resource.reasons.length) {
        try {
          const {needed} = this.repo.contentLoss.plan(key,inventory,missing);
          snapshot.commands = this.commands(key,inventory,needed);
        } catch { block("loss-invalidation-blocked","Selection, ownership or demand cannot be proven."); }
      }
      if (!missing.length && snapshot.commands.length && observed.some(f=>!f.selected && f.presence==="present"))
        block("unsupported-repair","Surviving unselected files require verification before reacquisition.");
      if (!resource.reasons.length) {
        resource.action = publicationRepair({content:resource.canonical.state,view:view.state,missingDemand:!!snapshot.commands.length});
        if (resource.action!=="none" && (files.length>20 || entries.length>20 || jobs.length>20 ||
            (database?.links.length ?? 0)>20 || (database?.versions.length ?? 0)>20 || snapshot.commands.length>20 || inventory.files.length>20 ||
            inventory.members.length>20 || new Set(inventory.claims.map(c=>c.id)).size>20 ||
            JSON.stringify([database,inventory]).length>65536 || JSON.stringify(view.manifest).length>65536)) {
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
    resource.revision = recoveryDigest([resource,snapshot.fence,snapshot.commands,snapshot.view.evidence]);
    return snapshot;
  }
}

class InspectionBlocked extends Error {}
