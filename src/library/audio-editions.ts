import { activateSelection } from "@podible/engine/activation";
import {
  audioEditionLabels, audioEditionSchema, performancePolicy as policy, performanceSchema as constraints,
  type AudioEdition, type PerformanceConstraints as Constraints,
} from "@podible/books/performance";
import { physicalFileProof } from "../media/file-inventory";
import { bookPartWriters } from "./book-parts";
import { z } from "zod";
import type { JobStore } from "../db/job-store";
import type { AcquisitionParts } from "../db/lifecycle/parts";
import type { BookAssets } from "./book-assets";
import type { BookCatalog } from "./book-catalog";

export { audioEditionLabels, audioEditionSchema, type AudioEdition };
export { matchesPerformance, performanceFields } from "@podible/books/performance";

type Decision = Pick<JobStore,"discoveryDecision">;
type Update = Decision & Pick<JobStore,"saveDiscoveryDecision">;
type Assignment = { acquisitionParts: Pick<AcquisitionParts,"requestedParts"> };
type EditionStatusReads = Decision & Assignment & Pick<JobStore,"latestDiscovery" | "getJobStatus" | "getJobs"> & {
  assets: Pick<BookAssets,"editions">;
};

const id = z.int().positive();
const decision = z.strictObject({
  policy:z.string(), bookId:id, edition:audioEditionSchema, spec:constraints.optional(),
  noMatch:z.literal(true).optional(),
  candidate:z.strictObject({id,count:id,ready:z.literal(true).optional()}).optional(),
});
type EditionRequest = z.infer<typeof decision>;

export const audioEditionStatusSchema = z.object({
  edition: audioEditionSchema,
  status: z.enum(["idle", "queued", "searching", "importing", "ready", "no_match", "failed"]),
  jobId: z.number().int().positive().nullable(),
  manifestationId: z.number().int().positive().nullable(),
});
type Status = z.infer<typeof audioEditionStatusSchema>;

function getRequest(repo: Decision, jobId: number): EditionRequest {
  const request = decision.parse(repo.discoveryDecision(jobId));
  if (request.policy !== policy(request.edition,request.spec ?? {})) throw Error("Audiobook policy changed");
  return request;
}

export function recoveryPerformance(repo:Decision & Pick<JobStore,"latestDiscovery">,bookId:number,key:string) {
  const existing = repo.latestDiscovery(bookId,key);
  if (existing===null) throw Error("Missing performance evidence");
  const {edition,spec,policy,bookId:owner} = getRequest(repo,existing);
  if (owner!==bookId || policy!==key) throw Error("Changed performance evidence");
  return {existing,edition,policy,required:false,decision:{bookId,edition,spec,policy}};
}

export function readAudioEditionStatus(repo: EditionStatusReads, bookId: number, edition: AudioEdition, spec:Constraints={}): Status {
  const jobId = repo.latestDiscovery(bookId,policy(edition,spec));
  const status = (value: Status["status"], manifestationId: number | null = null): Status =>
    ({ edition, status: value, jobId, manifestationId });
  if (jobId === null) return status("idle");
  const request = getRequest(repo, jobId);
  const candidate = request.candidate;
  if (candidate?.ready) {
    const option = repo.assets.editions(bookId).options.find(entry => entry.manifestation.id === candidate.id);
    return option?.manifestation.kind === "audio" &&
      option.containers.length === candidate.count ? status("ready", candidate.id) : status("failed");
  }
  const parent = repo.getJobStatus(jobId);
  if (parent === "queued") return status(candidate ? "importing" : "queued");
  if (parent === "running") return status(candidate ? "importing" : "searching");
  const downstream = Object.values(candidate ? repo.acquisitionParts.requestedParts(jobId,candidate.id) : {}).map(part=>part.writer);
  if ([...repo.getJobs(downstream).values()].some((job) => job.status === "queued" || job.status === "running"))
    return status("importing");
  return status(!downstream.length && request.noMatch && parent === "succeeded" ? "no_match" : "failed");
}

export function queueAudioEditionRequest(repo: EditionStatusReads & Pick<JobStore,"transaction" | "admit"> & {catalog:Pick<BookCatalog,"recordRequest">}, bookId: number, edition: AudioEdition, userId?:number, spec:Constraints={}): Status {
  return repo.transaction(() => {
    if (userId != null) repo.catalog.recordRequest(bookId,userId,undefined,policy(edition,spec));
    const existing = readAudioEditionStatus(repo, bookId, edition,spec);
    if (existing.status === "ready" || existing.status === "importing") return existing;
    repo.admit({kind:"book",bookId,formats:["audio"],performance:{
      policy:policy(edition,spec),edition,existing:existing.jobId,
      required:existing.status==="queued" || existing.status==="searching",
      decision:decision.parse({bookId,edition,policy:policy(edition,spec),spec:userId == null ? undefined : spec}),
    }});
    return readAudioEditionStatus(repo,bookId,edition,spec);
  });
}

export function requireAudioEditionRequest(repo: Decision & Pick<JobStore,"latestDiscovery">, jobId: number, bookId: number, edition: AudioEdition) {
  const request = getRequest(repo, jobId);
  const spec = constraints.parse(request.spec ?? {});
  if (request.bookId !== bookId || request.edition !== edition || repo.latestDiscovery(bookId,policy(edition,spec)) !== jobId)
    throw new Error("Audiobook edition request no longer matches this acquisition");
  return spec;
}

export function markAudioEditionNoMatch(repo: Update, jobId: number): void {
  const request = getRequest(repo, jobId);
  // A failed import with assigned parts takes precedence over this search outcome.
  repo.saveDiscoveryDecision(jobId, { ...request, noMatch: true });
}

export function stageAudioEdition(repo: Update & {assets:Pick<BookAssets,"getManifestation">}, jobId: number, id: number, count: number): void {
  const request = getRequest(repo, jobId);
  const manifestation = repo.assets.getManifestation(id);
  if (manifestation?.book_id !== request.bookId || manifestation.kind !== "audio")
    throw new Error("Audiobook edition manifestation does not belong to the request");
  if (request.candidate && (request.candidate.id !== id || request.candidate.count !== count))
    throw new Error("Audiobook edition candidate changed");
  if (!request.candidate) repo.saveDiscoveryDecision(jobId, { ...request, candidate: { id, count } });
}

export function audioEditionPart(repo: Decision & Assignment, jobId: number, id: number | null, index: number | null) {
  const request = getRequest(repo, jobId);
  const candidate = request.candidate;
  if (!candidate || candidate.id !== id || index === null || index < 0 || index >= candidate.count)
    throw new Error("Audiobook part does not belong to this edition request");
  return { part:repo.acquisitionParts.requestedParts(jobId,id)[index] };
}

export async function finalizeAudioEdition(
  repo: Parameters<typeof bookPartWriters>[0] &
    Update & Assignment & Pick<JobStore,"transaction" | "latestDiscovery"> & {
      assets: Pick<BookAssets,"getManifestation" | "listAssetsByManifestation" | "isManifestationBlocked" |
        "editions" | "stageSelection" | "settleSelection">;
    },
  jobId: number, manifestationId: number, assertWanted?: () => void,
) {
  const version = repo.assets.getManifestation(manifestationId);
  if (!version) throw Error("Missing verified audiobook performance");
  await activateSelection({
    transaction:commit => repo.transaction(commit), assertActive:assertWanted,
    ledger:repo.assets, version, incumbent:null, initial:true,
    read() {
      const request = getRequest(repo, jobId);
      const candidate = request.candidate;
      const manifestation = repo.assets.getManifestation(manifestationId);
      if (!candidate || candidate.id !== manifestationId || manifestation?.book_id !== request.bookId || manifestation.kind !== "audio")
        throw new Error("Audiobook edition changed identity before publication");
      if (candidate.ready || repo.latestDiscovery(request.bookId,policy(request.edition,request.spec ?? {})) !== jobId ||
          repo.assets.isManifestationBlocked(manifestationId)) return;
      const assets = repo.assets.listAssetsByManifestation(manifestationId);
      if (assets.length < candidate.count) return;
      const parts = bookPartWriters(repo, {bookId:request.bookId, candidateId:manifestationId, parts:candidate.count,
        audioEditionRequestId:jobId}, assets);
      const files = assets.map(asset => repo.assets.getAssetFiles(asset.id));
      const assigned = repo.acquisitionParts.requestedParts(jobId,candidate.id);
      if (parts.kind === "mismatch" || assets.some((asset, index) => {
        const expected = assigned[index];
        return !expected || asset.source_release_id !== expected.releaseId || parts.writers[index]!.id !== expected.writer ||
          !asset.mime.startsWith("audio/") || !files[index]!.length ||
          files[index]!.some(file => file.size <= 0 || file.duration_ms <= 0);
      })) throw new Error("Requested audiobook does not contain playable audio for all ordered parts");
      if (assets.some(asset => repo.bookReleases.get(asset.source_release_id!)?.status !== "imported")) return;
      const {publisher} = parts.choice;
      if (!publisher) throw Error("Missing verified audiobook performance");
      const identity = JSON.stringify([request,assigned,parts.choice,assets.map(asset=>asset.id),
        files.map(group => group.map(file => [file.id,file.path,file.size,file.duration_ms]))]);
      const {bookId, edition, spec} = request;
      const item = "audio:" + bookId;
      const destination = spec && {
        key:policy(edition,spec), includeDefault:!repo.assets.editions(bookId).audio,
        label:[audioEditionLabels[edition],spec.language,spec.narrator].filter(Boolean).join(", "),
      };
      const bindings = !destination || destination.includeDefault ? [{itemId:item,identity}] : [];
      if (destination) bindings.push({itemId:item+":"+destination.key,identity});
      return {bindings,publisher,destination,evidence:{request,candidate,files:files.flat()}};
    },
    verify:async selected => await physicalFileProof(selected.files) !== null ? null : "Requested audiobook files could not be verified",
    changed:"Publication changed during verification",
    record(status,reason,selected) {
      if (status!=="active") throw Error(reason ?? "Requested performance changed during verification");
      selected.candidate.ready = true;
      repo.saveDiscoveryDecision(jobId, selected.request);
    },
  });
}
