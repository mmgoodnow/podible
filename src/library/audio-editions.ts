import {
  audioEditionLabels, audioEditionSchema, performancePolicy as policy, performanceSchema as constraints,
  type AudioEdition, type PerformanceConstraints as Constraints,
} from "@podible/books/performance";
import { z } from "zod";
import type { LibraryStore } from "../db/library-store";
import type { BookAssets } from "./book-assets";
import type { BookCatalog } from "./book-catalog";

export { audioEditionLabels, audioEditionSchema, type AudioEdition };
export { matchesPerformance, performanceFields } from "@podible/books/performance";

type Decision = Pick<LibraryStore,"discoveryDecision">;
type EditionStatusReads = Decision & Pick<LibraryStore,"latestDiscovery" | "discoveryProgress"> & {
  assets: Pick<BookAssets,"editions"|"selectedRecording">;
};

const id = z.int().positive();
const decision = z.strictObject({
  policy:z.string(), bookId:id, edition:audioEditionSchema, spec:constraints.optional(), specific:z.literal(true).optional(),
  noMatch:z.literal(true).optional(),
  candidate:z.strictObject({id,count:id,ready:z.literal(true).optional()}).optional(),
});
type EditionRequest = z.infer<typeof decision>;

export function parseEditionRequest(data: unknown) {
  const request = decision.parse(data);
  if (request.policy !== policy(request.edition,request.spec ?? {})) throw Error("Audiobook policy changed");
  return request;
}

export const audioEditionStatusSchema = z.object({
  edition: audioEditionSchema,
  status: z.enum(["idle", "queued", "searching", "importing", "ready", "no_match", "failed"]),
  jobId: z.number().int().positive().nullable(),
  manifestationId: z.number().int().positive().nullable(),
});
type Status = z.infer<typeof audioEditionStatusSchema>;

function getRequest(repo: Decision, jobId: number): EditionRequest {
  return parseEditionRequest(repo.discoveryDecision(jobId));
}

export function recoveryPerformance(repo:Decision & Pick<LibraryStore,"latestDiscovery">,bookId:number,key:string) {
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
      repo.assets.selectedRecording(bookId,request.policy,candidate.id) ? status("ready", candidate.id) : status("failed");
  }
  const progress = repo.discoveryProgress(jobId);
  if (progress.status === "queued" || progress.status === "running") {
    if (progress.transferring || candidate) return status("importing");
    if (progress.waitingForRetry) return status("no_match");
    return status(progress.status === "queued" ? "queued" : "searching");
  }
  return status(request.noMatch && progress.status === "succeeded" ? "no_match" : "failed");
}

export function queueAudioEditionRequest(repo: EditionStatusReads & Pick<LibraryStore,"transaction" | "admit"> & {catalog:Pick<BookCatalog,"recordRequest">}, bookId: number, edition: AudioEdition, userId?:number, spec:Constraints={}): Status {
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
