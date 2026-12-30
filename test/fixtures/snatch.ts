import { forQueueBookSelection } from "./inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import type { TestStores } from "./stores";
import type { WorkerHost } from "./native-worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

type Selection = Parameters<typeof queueBookSelection>[1];
type Settings = ReturnType<WorkerHost["getSettings"]>;

export async function dispatchSelection(repo: TestStores, settings: Settings, request: Selection) {
  const { acquisitionId, idempotent } = queueBookSelection(forQueueBookSelection(repo), request);
  const tick = operationDispatcher({ db: repo.db, getSettings: () => settings,
    downloadNetworkAvailable: async () => true, onLog() {} });
  const operation = () => repo.operations.get("acquisition:" + acquisitionId)!;
  for (let i = 0; i < 10 && operation().status === "ready"; i++) {
    if (!await tick()) break;
  }
  if (operation().failure) throw new Error(operation().failure!);
  return { acquisitionId, idempotent, operation };
}

export async function manualSnatch(repo: TestStores, settings: Settings,
  request: Omit<Selection, "parts"> & Selection["parts"][number]) {
  const result=await dispatchSelection(repo,settings,{...request,parts:[request]});
  const rows=repo.db.query<{id:number},[string]>(`
    SELECT r.id FROM book_offers r JOIN lifecycle_release_sources s ON s.release_id='book:'||r.id
    WHERE s.acquisition_id=?`).all(result.acquisitionId);
  const release=rows.length===1 && repo.bookReleases.get(rows[0]!.id);
  if (!release) throw Error("Missing or ambiguous source for "+result.acquisitionId+" ("+result.operation().status+")");
  return {...result,release};
}
