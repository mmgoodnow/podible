import { queueBookSelection } from "../../src/media/book-selection";
import type { BooksRepo } from "../../src/repo";
import type { WorkerContext } from "../../src/worker/context";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

type Selection = Parameters<typeof queueBookSelection>[1];
type Part = Omit<Selection["parts"][number], "mediaType"> & { providerGuid?: string | null };
type Group = Omit<Selection, "parts"> & { parts: readonly Part[] };
type Client = Required<Pick<WorkerContext, "bookTorrentClient">>;
type Settings = ReturnType<WorkerContext["getSettings"]>;

export async function dispatchSelection(repo: BooksRepo, settings: Settings, request: Group, client: Client) {
  const { jobId, idempotent } = queueBookSelection(repo, {
    ...request,
    parts: request.parts.map(part => ({
      ...part, mediaType: request.mediaType, guid: part.providerGuid ?? part.guid,
    })),
  });
  const tick = operationDispatcher({ repo, getSettings: () => settings, ...client,
    downloadNetworkAvailable: async () => true, onLog() {} });
  const operation = () => repo.operations.get(repo.getJobExecution(jobId)!.run_id)!;
  for (let i = 0; i < 10 && operation().status === "ready"; i++) {
    if (!await tick()) break;
  }
  const job = repo.getJob(jobId)!;
  if (job.error) throw new Error(job.error);
  return { job, jobId, idempotent };
}

export async function manualGroup(repo: BooksRepo, settings: Settings, request: Group, client: Client) {
  const { job, jobId, idempotent } = await dispatchSelection(repo, settings, request, client);
  const destinations = request.parts.map((_, index) => repo.acquisitionParts.destination(job, index));
  const results = destinations.map(destination => {
    const release = destination && repo.bookReleases.get(destination.releaseId!);
    if (!release) throw new Error("Missing selection destination for job " + jobId);
    return { jobId, idempotent, release };
  });
  return { results, manifestationId: destinations[0]?.manifestationId ?? null };
}

export async function manualSnatch(repo: BooksRepo, settings: Settings,
  request: Omit<Selection, "parts"> & Part, client: Client) {
  const group = await manualGroup(repo, settings, { ...request, parts: [request] }, client);
  return group.results[0]!;
}
