import type { WorkerTask } from "./context";
import type { SealedSource } from "../media/download-observation";
import { downloadComplete } from "../media/download-lifecycle";
import { adoptReservedMembers } from "../media/download-members";
import { RejectedRelease } from "@podible/engine/acquisition";
import { candidateRejection } from "@podible/engine/rules";
import { familyFor } from "../media/item-family";
import type { Scope } from "./acquisition-operation";
import type { OrderedInput } from "./acquisition-input";
import type { Coverage } from "@podible/engine/item";
import type { ReleaseChoice, Selection } from "@podible/application/item-command";
import type { ItemServices } from "../media/item-family";
import { downloadLocation, observedRegistration } from "../media/transfer-controls";
import { downloadDirectory } from "../media/transfer-manager";

export function authorize({ctx:{repo,itemServices:services},job,active:lease}: Scope<WorkerTask<"itemJobs">>) {
  if (!services) throw new Error("Unconfigured item job");
  const jobs = repo.itemJobs;
  const {command,active} = jobs.authorize(job.id,job.payload_json,lease);
  const family = familyFor(services.families,jobs.family(command.workId));
  return {command,jobs,family,services,active};
}

export function blockedChoice({turn:{ctx:{repo}}}:OrderedInput,choice:ReleaseChoice) {
  const part = choice.parts.find(({release,transfer}) =>
    repo.releaseHealth.isOfferBlocked({key:release.id,infoHash:transfer.nativeId}));
  if (part) return new RejectedRelease("blocked",part.release.id,part.transfer.nativeId);
}

export function assessChoice(input:OrderedInput,choice:ReleaseChoice,coverage?:Coverage) {
  const {scope,subject} = input;
  const failure = blockedChoice(input,choice);
  if (failure) return failure;
  const listings = choice.parts.map(({release}) => Object.freeze(release));
  for (const item of scope.items) {
    const evidence = coverage
      ? { phase:"imported" as const,files:coverage.find(row => row.itemId === item.id)!.files }
      : { phase:"release" as const };
    const reason = candidateRejection(evidence.phase,scope.action === "upgrade",
      subject.assess(item.id,listings,evidence,input.family.sources.probe(item.files,listings,evidence)));
    if (reason) return new RejectedRelease(reason,choice.parts[0].release.id);
  }
}

export async function inspectRegisteredMembers(
  { client, storage }: Pick<ItemServices, "client" | "storage">,
  { transfer }: Selection, source: SealedSource, active: () => void,
) {
  active();
  const {row,reservation} = source;
  observedRegistration(row,transfer);
  const { contentRoot, downloadRoot: downloads } = storage;
  const location = downloadLocation(transfer);
  const sourceRoot = downloadDirectory({ downloadRoot: downloads, rootId: location.rootId }, location);
  if (!reservation?.ready || !reservation.sealed || client.id !== transfer.clientId ||
      reservation.clientId !== transfer.clientId || reservation.infoHash !== transfer.nativeId ||
      source.contentRoot !== contentRoot || source.sourceRoot !== sourceRoot ||
      reservation.contentRoot !== contentRoot || reservation.sourceRoot !== sourceRoot)
    throw Error("Unverified sealed registration");
  const ref = {clientId:transfer.clientId,nativeId:transfer.nativeId};
  const files = () => client.files(ref);
  if (!row.registrationDigest || !downloadComplete(row) || row.sizeBytes !== reservation.files.reduce((sum,file) => sum + file.size,0))
    throw Error("Unverified completed registration");
  const stored = await adoptReservedMembers({contentRoot,sourceRoot,downloads,reservation,active,files,initial:await files()});
  if (!stored.length) throw Error("Invalid inspected member selection");
  return stored;
}
