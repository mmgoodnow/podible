import { forQueueBookSelection } from "./inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import type { TestStores } from "./stores";
import type { WorkerHost } from "./native-worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

type Selection = Parameters<typeof queueBookSelection>[1];
type Part = Omit<Selection["parts"][number], "mediaType"> & { providerGuid?: string | null };
type Group = Omit<Selection, "parts"> & { parts: readonly Part[] };
type Client = Required<Pick<WorkerHost, "bookTorrentClient">>;
type Settings = ReturnType<WorkerHost["getSettings"]>;

export async function dispatchSelection(repo: TestStores, settings: Settings, request: Group, client: Client) {
  const { acquisitionId, idempotent } = queueBookSelection(forQueueBookSelection(repo), {
    ...request,
    parts: request.parts.map(part => ({
      ...part, mediaType: request.mediaType, guid: part.providerGuid ?? part.guid,
    })),
  });
  const jobId = repo.jobs.acquisitionReceipt(acquisitionId);
  const tick = operationDispatcher({ db: repo.db, getSettings: () => settings, ...client,
    downloadNetworkAvailable: async () => true, onLog() {} });
  const operation = () => repo.operations.get("acquisition:" + acquisitionId)!;
  for (let i = 0; i < 10 && operation().status === "ready"; i++) {
    if (!await tick()) break;
  }
  const job = repo.jobs.getJob(jobId)!;
  if (job.error) throw new Error(job.error);
  return { job, jobId, idempotent };
}

export async function manualGroup(repo: TestStores, settings: Settings, request: Group, client: Client) {
  const { job, jobId, idempotent } = await dispatchSelection(repo, settings, request, client);
  const destinations = request.parts.map((_, index) => repo.jobs.acquisitionParts.destination(job, index));
  const results = destinations.map(destination => {
    const release = destination && repo.bookReleases.get(destination.releaseId!);
    if (!release) throw new Error("Missing selection destination for job " + jobId);
    return { jobId, idempotent, release };
  });
  return { results, manifestationId: destinations[0]?.manifestationId ?? null };
}

export async function manualSnatch(repo: TestStores, settings: Settings,
  request: Omit<Selection, "parts"> & Part, client: Client) {
  const group = await manualGroup(repo, settings, { ...request, parts: [request] }, client);
  return group.results[0]!;
}
