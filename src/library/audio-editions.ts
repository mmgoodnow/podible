import { activateSelection } from "@podible/engine/activation";
import { createHash } from "node:crypto";
import { inferLanguageFromReleaseTitles } from "@podible/policy/language";
import { physicalFileProof } from "../media/file-inventory";
import { bookPartWriters } from "./book-parts";
import { bookJobs } from "../media/formats";
import { z } from "zod";
import type { BooksRepo } from "../repo";

export const audioEditionSchema = z.enum(["dramatized", "narrated"]);
export type AudioEdition = z.infer<typeof audioEditionSchema>;
export const audioEditionLabels: Record<AudioEdition, string> = {
  dramatized: "Dramatized / GraphicAudio",
  narrated: "Narrated audiobook",
};

export const performanceFields = {
  language:z.string().trim().toLowerCase().regex(/^[a-z]{2}$/).optional(),
  narrator:z.string().trim().min(1).max(120).regex(/^[^\p{C}]+$/u).optional(),
};
const constraints = z.strictObject(performanceFields);
type Constraints = z.infer<typeof constraints>;
function policy(edition:AudioEdition, {language,narrator}:Constraints) {
  if (!language && !narrator) return edition;
  const digest = createHash("sha256").update(JSON.stringify([language,narrator?.normalize().toLowerCase()])).digest("hex");
  return edition+":"+digest;
}
export function matchesPerformance(title:string, requested:Constraints) {
  if (requested.language && inferLanguageFromReleaseTitles([title]) !== requested.language) return false;
  if (!requested.narrator) return true;
  const words = (text:string) => text.normalize().toLowerCase().replace(/[^\p{L}\p{N}]+/gu," ").trim();
  const name = words(requested.narrator);
  return !!name && (" "+words(title)+" ").includes(" "+name+" ");
}
const latestKey = (bookId: number, edition: AudioEdition, spec:Constraints = {}) => `book-audio-edition:${bookId}:${policy(edition,spec)}`;
const requestKey = (jobId: number) => `book-audio-edition-request:${jobId}`;
type Part = { releaseId: number; downloadJobId: number; importJobId?: number };
type EditionRequest = {
  spec?: Constraints;
  bookId: number;
  edition: AudioEdition;
  noMatch?: true;
  candidate?: { id: number; count: number; parts: Record<number, Part>; ready?: true };
};

export const audioEditionStatusSchema = z.object({
  edition: audioEditionSchema,
  status: z.enum(["idle", "queued", "searching", "importing", "ready", "no_match", "failed"]),
  jobId: z.number().int().positive().nullable(),
  manifestationId: z.number().int().positive().nullable(),
});
type Status = z.infer<typeof audioEditionStatusSchema>;

function getRequest(repo: BooksRepo, jobId: number): EditionRequest {
  const request = repo.getJsonState<EditionRequest>(requestKey(jobId));
  if (!request) throw new Error("Missing audiobook edition request");
  return request;
}

export function readAudioEditionStatus(repo: BooksRepo, bookId: number, edition: AudioEdition, spec:Constraints={}): Status {
  const jobId = repo.getJsonState<number>(latestKey(bookId, edition,spec));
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
  if (parent === "queued") return status("queued");
  if (parent === "running") return status(candidate ? "importing" : "searching");
  const downstream = Object.values(candidate?.parts ?? {}).map((part) => part.importJobId ?? part.downloadJobId);
  if ([...repo.getJobs(downstream).values()].some((job) => job.status === "queued" || job.status === "running"))
    return status("importing");
  return status(request.noMatch && parent === "succeeded" ? "no_match" : "failed");
}

export function queueAudioEditionRequest(repo: BooksRepo, bookId: number, edition: AudioEdition, userId?:number, spec:Constraints={}): Status {
  return repo.transaction(() => {
    if (userId != null) repo.catalog.recordRequest(bookId,userId,undefined,policy(edition,spec));
    const existing = readAudioEditionStatus(repo, bookId, edition,spec);
    if (existing.status !== "idle" && existing.status !== "failed" && existing.status !== "no_match") return existing;
    const job = repo.createJob({ type: bookJobs.acquire, bookId, payload: { bookId, media: ["audio"], audioEdition: edition } });
    repo.setJsonState(requestKey(job.id), { bookId, edition, spec:userId == null ? undefined : spec } satisfies EditionRequest);
    repo.setJsonState(latestKey(bookId, edition,spec), job.id);
    return { edition, status: "queued", jobId: job.id, manifestationId: null };
  });
}

export function requireAudioEditionRequest(repo: BooksRepo, jobId: number, bookId: number, edition: AudioEdition) {
  const request = getRequest(repo, jobId);
  const spec = constraints.parse(request.spec ?? {});
  if (request.bookId !== bookId || request.edition !== edition || repo.getJsonState(latestKey(bookId, edition,spec)) !== jobId)
    throw new Error("Audiobook edition request no longer matches this acquisition");
  return spec;
}

export function markAudioEditionNoMatch(repo: BooksRepo, jobId: number): void {
  repo.setJsonState(requestKey(jobId), { ...getRequest(repo, jobId), noMatch: true });
}

export function stageAudioEdition(repo: BooksRepo, jobId: number, id: number, count: number): void {
  const request = getRequest(repo, jobId);
  const manifestation = repo.assets.getManifestation(id);
  if (manifestation?.book_id !== request.bookId || manifestation.kind !== "audio")
    throw new Error("Audiobook edition manifestation does not belong to the request");
  if (request.candidate && (request.candidate.id !== id || request.candidate.count !== count))
    throw new Error("Audiobook edition candidate changed");
  if (!request.candidate) repo.setJsonState(requestKey(jobId), { ...request, candidate: { id, count, parts: {} } });
}

export function audioEditionPart(repo: BooksRepo, jobId: number, id: number | null, index: number | null) {
  const request = getRequest(repo, jobId);
  const candidate = request.candidate;
  if (!candidate || candidate.id !== id || index === null || index < 0 || index >= candidate.count)
    throw new Error("Audiobook part does not belong to this edition request");
  return { request, candidate, index, part: candidate.parts[index] };
}

export function recordAudioEditionPart(repo: BooksRepo, jobId: number, id: number | null, sequence: number | null, part: Part): void {
  const state = audioEditionPart(repo, jobId, id, sequence);
  if (state.part && (state.part.releaseId !== part.releaseId || state.part.downloadJobId !== part.downloadJobId))
    throw new Error("Audiobook edition part changed release");
  state.candidate.parts[state.index] = part;
  repo.setJsonState(requestKey(jobId), state.request);
}

export async function finalizeAudioEdition(repo: BooksRepo, jobId: number, manifestationId: number, assertWanted?: () => void) {
  function read() {
    const request = getRequest(repo, jobId);
    const candidate = request.candidate;
    const manifestation = repo.assets.getManifestation(manifestationId);
    if (!candidate || candidate.id !== manifestationId || manifestation?.book_id !== request.bookId || manifestation.kind !== "audio")
      throw new Error("Audiobook edition changed identity before publication");
    if (candidate.ready || repo.getJsonState(latestKey(request.bookId, request.edition,request.spec)) !== jobId ||
        repo.assets.isManifestationBlocked(manifestationId)) return;
    const assets = repo.assets.listAssetsByManifestation(manifestationId);
    if (assets.length < candidate.count) return;
    const parts = bookPartWriters(repo, {bookId:request.bookId, candidateId:manifestationId, parts:candidate.count,
      audioEditionRequestId:jobId}, assets);
    const files = assets.map(asset => repo.assets.getAssetFiles(asset.id));
    if (parts.kind === "mismatch" || assets.length !== candidate.count || assets.some((asset, index) => {
      const expected = candidate.parts[index];
      return !expected || asset.sequence_in_manifestation !== index || asset.source_release_id !== expected.releaseId ||
        (parts.kind === "mapped" && parts.writers[index]!.id !== (expected.importJobId ?? expected.downloadJobId)) ||
        !asset.mime.startsWith("audio/") || !files[index]!.length ||
        files[index]!.some(file => file.size <= 0 || file.duration_ms <= 0);
    })) throw new Error("Requested audiobook does not contain playable audio for all ordered parts");
    if (assets.some(asset => repo.bookReleases.get(asset.source_release_id!)?.status !== "imported")) return;
    return {request, candidate, files:files.flat(), publisher:parts.kind === "mapped" ? parts.choice.publisher : null, identity:JSON.stringify([
      request, parts.kind === "mapped" ? parts.choice : null, assets.map(asset => asset.id),
      files.map(group => group.map(file => [file.id,file.path,file.size,file.duration_ms])),
    ])};
  }

  await activateSelection({
    transaction:commit => repo.transaction(commit),
    assertActive:assertWanted,
    read() {
      const current = read();
      if (!current) return;
      return {bindings:[{itemId:"audio:" + current.request.bookId,identity:current.identity}], evidence:current};
    },
    verify:async selected => await physicalFileProof(selected.files) !== null,
    changed() { throw new Error("Publication changed during verification"); },
    unverified() { throw new Error("Requested audiobook files could not be verified"); },
    promote(selected) {
      const incumbent = repo.assets.editions(selected.request.bookId).audio;
      repo.assets.setManifestationPreference(manifestationId, incumbent ? -1 : 0, incumbent ? null : selected.publisher);
      const {spec,edition} = selected.request;
      if (spec) {
        const label = [audioEditionLabels[edition],spec.language,spec.narrator].filter(Boolean).join(", ");
        repo.assets.publishPerformance(manifestationId,policy(edition,spec),selected.publisher,label);
      }
      selected.candidate.ready = true;
      repo.setJsonState(requestKey(jobId), selected.request);
    },
  });
}
