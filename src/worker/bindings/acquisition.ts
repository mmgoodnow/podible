import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import type { TorrentClient } from "../../media/torrent-client";
import type { Download } from "../../media/transfer-manager";
import type { bookReleases } from "../../runtime/persistence/books";
import { settings } from "../../runtime/persistence/accounts";
import { operations } from "../../runtime/persistence/jobs";
import { rankings, registrations, selections } from "../../runtime/persistence/lifecycle";
import { registrationCache, releaseHealth, releaseInbox, trackerAnnounces } from "../../runtime/persistence/transfers";
import type { Intent, SelectionGrant } from "../acquisition-types";
import { methods, provider, write, writes, type Evidence } from "../binding";
import { registerGroup, type RegisterGroup, type Transfer } from "../download-plan";
import type { WatchedMember } from "../../media/download-observation";
import { readAcquisition, type Projection } from "../acquisition";
import type { BaseTurn } from "../turn";

// Only the engine may dispatch the binding's registration command. A
// settlement or a publication-only task has no such grant to begin with.
export function acquisitionEvidence<Task extends object,Input,T,A,R,D,S,I,V,C,G extends object,M extends WatchedMember>(
  project: Projection<Task,Input,T,A,R,D,S,I,V,C,G,M>,
  dependencies: NoInfer<Task & {register?:Transfer<R,D,S,G,M>["register"]}>,
  input: NoInfer<Input>,
):Evidence<Intent|null> {
  const task = {...dependencies};
  const {register} = task;
  delete task.register;
  return use => use(readAcquisition, {project,task,...(register && {register})},input);
}

export function registrationRights(turn: BaseTurn, store: ReturnType<typeof registrations>) {
  return {
    transaction: turn.transaction,
    registrations: methods(store, "admit", "release", "assertWritable", "settleAdd"),
  };
}

export function acquisitionCommands(db: Database, jobs: JobStore, turn: BaseTurn,
  holds = registrations(db, jobs.writeFence(db)), selected = selections(db, jobs.writeFence(db))) {
  const guard = jobs.writeFence(db);
  const plans = rankings(db, guard);
  function prior(acquisitionId: string, item?: string) {
    return {
      read(id: string) {
        turn.check();
        const plan = plans.read(id);
        if (plan === null && item !== undefined) throw Error("Mismatched selection checkpoint");
        if (plan !== null && (typeof plan !== "object" || !("acquisitionId" in plan) || plan.acquisitionId !== acquisitionId))
          throw Error("Ranking belongs to a different acquisition");
        return plan;
      },
      history() {
        turn.check();
        return jobs.candidateHistory(turn.job.id, acquisitionId, item);
      },
    };
  }
  return {
    prior,
    selection(acquisitionId: string, scope: SelectionGrant["scope"], bookItem?: string): SelectionGrant {
      const {read, history} = prior(acquisitionId, bookItem);
      function save(plan: Parameters<typeof plans.save>[0]) {
        turn.check();
        if (plan.acquisitionId !== acquisitionId) throw Error("Ranking belongs to a different acquisition");
        return plans.save(plan);
      }
      // Book progress owns its checkpoint transaction. Video and ordered
      // selection must instead join the caller's existing transaction.
      return {
        scope() { turn.check(); return scope(); },
        history,
        rankings: {read, save: bookItem === undefined ? save : write(turn, save)},
      };
    },
    releaseHealth: methods(releaseHealth(db, guard), "isOfferBlocked", "assertEligible"),
    journal: registrationRights(turn, holds),
    operations: methods(operations(db, guard), "enqueue"),
    selections: methods(selected, "remember"),
  };
}

export function viewState(db: Database, jobs: JobStore) {
  return methods(settings(db, jobs.writeFence(db)), "getJsonState", "setJsonState");
}

export function indexedCommands(db: Database, jobs: JobStore, turn: BaseTurn,
  releases: Pick<ReturnType<typeof bookReleases>, "get">, cache = registrationCache(db, jobs)) {
  const guard = jobs.writeFence(db);
  const state = viewState(db, jobs);
  const base = acquisitionCommands(db, jobs, turn);
  return {
    ...base,
    copyWriter: {selections: base.selections, bookReleases: methods(releases, "get")},
    ...state,
    state: {transaction: turn.transaction, ...state},
    scope() { turn.check(); return jobs.acquisitionScope(turn.job); },
    ...methods(jobs, "admit"),
    releaseInbox: methods(releaseInbox(db, guard), "entries", "recordPick"),
    trackerAnnounces: methods(trackerAnnounces(db, guard), "currentMetainfo"),
    registrationCache: methods(cache, "registration", "pinned"),
    providerCache: {
      transaction: turn.transaction,
      getJsonState: state.getJsonState,
      ...writes(turn, state, "setJsonState"),
      registrationCache: {
        namespace: cache.namespace,
        ...methods(cache, "get", "blockedUntil"),
        ...writes(turn, cache, "defer", "put"),
      },
    },
  };
}

export function inspectionClient(turn: Pick<BaseTurn, "active">, client: TorrentClient,
  clientId: string, nativeId: string): Pick<TorrentClient, "id" | "inspect"> {
  return {
    id: client.id,
    inspect: provider(turn, (ref, files) => {
      if (ref.clientId !== clientId || ref.nativeId !== nativeId)
        throw Error("Interrupted registration changed identity");
      return client.inspect({ clientId, nativeId }, files);
    }),
  };
}

type Writer = { client: Download["client"]; acquisitionId: number; owner: string };
export function registerOwned(journal: Parameters<typeof registerGroup>[0], writer: Writer,
  ordered?: { active(): void }): RegisterGroup {
  return group => registerGroup(journal, {
    ...group,
    async prepare(...args) {
      const step = await group.prepare(...args);
      ordered?.active();
      if ("history" in step || step.client !== writer.client || step.acquisitionId !== writer.acquisitionId ||
          step.layout.owner !== writer.owner ||
          (ordered && (step.selection?.operationId !== writer.owner || step.layout.rootId !== "items")))
        throw Error("Registration does not belong to this acquisition");
      return step;
    },
  });
}
