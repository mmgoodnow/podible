import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import {
  advanceRehearsal as advance, prepareRehearsal as prepare, rehearsalStatus as status,
  boundEpisode, boundFile, boundTitle, maxFiles, maxRehearsals, operation,
  rehearsalAdvanceInput, rehearsalInput, rehearsalState, type Advance, type Prepare,
} from "../application/admin-rehearsal";
import { readMigrationInventory } from "./library-migration";

const recentKey = "library-rehearsal:recent";
const operationKey = (operationId: string) => `library-rehearsal:${operationId}`;
const list = z.array(z.string().uuid()).max(maxRehearsals);

type Read = { getJsonState(key: string): unknown };
type Changes = Read & {
  transaction<T>(run: import("../db-transaction").SyncTransactionCallback<T>): T;
  getSettings(): AppSettings;
  setJsonState(key: string, value: unknown): void;
};
type Options = { fetcher?: typeof fetch; label?: (title: string) => string };

function read(repo: Read, operationId: string) {
  const value = repo.getJsonState(operationKey(operationId));
  return value === null ? null : operation.parse(value);
}
function ids(repo: Read) { return list.parse(repo.getJsonState(recentKey) ?? []); }

export function latestRehearsal(repo: Read) {
  const id = ids(repo).at(-1);
  const op = id && read(repo, id);
  return op ? rehearsalState.parse(op) : null;
}

export function bindPreparation(repo: Changes, settings: () => AppSettings, { source, sourceId }: z.infer<typeof rehearsalInput>,
  options: Options): Prepare {
  return {
    destination: () => settings().storageRoot,
    currentPhase: () => latestRehearsal(repo)?.phase,
    async inventory() {
      const movie = source === "radarr";
      const current = settings();
      const [title, files, episodes] = await Promise.all([
        readMigrationInventory(current, source, `${movie ? "movie" : "series"}/${sourceId}`, boundTitle, options),
        readMigrationInventory(current, source, movie ? `moviefile?movieId=${sourceId}` : `episodefile?seriesId=${sourceId}`,
          z.array(boundFile).max(maxFiles), options),
        movie ? [] : readMigrationInventory(current, source, `episode?seriesId=${sourceId}`, z.array(boundEpisode).max(5000), options),
      ]);
      title.title = options.label?.(title.title) ?? title.title.slice(0, 300);
      return { title, files, episodes };
    },
    record(manifest, check) {
      const op = operation.parse(manifest);
      repo.transaction(() => {
        const history = ids(repo), latest = history.at(-1);
        check({
          active: !!latest && read(repo, latest)?.phase !== "rolled-back",
          count: history.length, root: repo.getSettings().storageRoot,
        });
        repo.setJsonState(operationKey(op.id), op);
        repo.setJsonState(recentKey, [...history, op.id]);
      });
    },
  };
}

export function bindAdvance(repo: Changes, id: string): Advance {
  return {
    change: update => repo.transaction(() => {
      const op = read(repo, id);
      if (!op || ids(repo).at(-1) !== id) throw new Error("This is not the current rehearsal.");
      if (update(op, () => repo.getSettings().storageRoot)) repo.setJsonState(operationKey(id), operation.parse(op));
      return { rehearsal: rehearsalState.parse(op) };
    }),
  };
}

export function rehearsalStatus(repo: Read) {
  return status({ latest: () => latestRehearsal(repo) });
}

export async function prepareRehearsal(repo: Changes, settings: AppSettings, input: z.infer<typeof rehearsalInput>, options: Options = {}) {
  const parsed = rehearsalInput.parse(input);
  return prepare(bindPreparation(repo, () => settings, parsed, options), parsed);
}

export function advanceRehearsal(repo: Changes, input: z.infer<typeof rehearsalAdvanceInput>) {
  const parsed = rehearsalAdvanceInput.parse(input);
  return advance(bindAdvance(repo, parsed.id), parsed);
}
