import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { randomUUID } from "node:crypto";
import { withKeyedMutex } from "../runtime/keyed-mutex";
import { effectCheckpoint, effectOperationId, manualEffectId, runEffectId } from "../runtime/execution-effects";
import { admitTorrentUse, assertTorrentBindingWritable, assertTorrentDatabaseWritable, finishTorrentUse, type TorrentRecordRef } from "./torrent-retirement-admission";

function store(db: Database, beforeWrite: () => void) {
  return {
    transaction<T>(action: SyncTransactionCallback<T>): T { return immediateTransaction(db, beforeWrite, action); },
    registrations:new RegistrationJournal(db,beforeWrite),
  };
}
const privateRef = (ref: TorrentRecordRef) => /^transmission:[a-f0-9-]{36}$/.test(ref.clientId);

/** Repository guard; called inside the same transaction as publishing a new binding. */
export function assertTorrentUseWritable(db: Database, ref: TorrentRecordRef) {
  if (privateRef(ref)) assertTorrentDatabaseWritable(db, ref);
}

export function checkDownloadAdmission(repo: Parameters<typeof admitTorrentUse>[0], ref: TorrentRecordRef) {
  if (privateRef(ref)) assertTorrentBindingWritable(repo, ref);
}

/** Caller holds the registration mutex. Only the matching successful binding
 * transaction can release an add whose daemon acknowledgement may be lost. */
function downloadAddId(ref: TorrentRecordRef, owner: string, acquisitionId: number, location: string) {
  return runEffectId(["download-add", owner, acquisitionId, ref.clientId, ref.infoHash, location]);
}

export function settleDownloadAdd(repo: Parameters<typeof admitTorrentUse>[0], ref: TorrentRecordRef,
  owner: string, acquisitionId: number, location: string, present: boolean) {
  if (!privateRef(ref)) return;
  effectCheckpoint();
  const id = downloadAddId(ref,owner,acquisitionId,location);
  const prior = repo.registrations.state(ref).users.find(user => user.operationId === id && !user.removing);
  if (prior) finishTorrentUse(repo,ref,prior.token);
  else if (present) throw new Error("Missing original download admission");
}

export function beginDownloadAdd(repo: Parameters<typeof admitTorrentUse>[0], ref: TorrentRecordRef,
  owner: string, acquisitionId: number, location: string) {
  if (!privateRef(ref)) return () => {};
  effectCheckpoint();
  const id = downloadAddId(ref,owner,acquisitionId,location);
  const token = admitTorrentUse(repo, ref, id ?? randomUUID());
  return () => {
    effectCheckpoint();
    finishTorrentUse(repo, ref, token);
  };
}

/** Hold durable admission across async daemon I/O and binding acknowledgement. Unknown outcomes retain the token. */
export async function withTorrentUse<T>(repo: Parameters<typeof admitTorrentUse>[0], ref: TorrentRecordRef,
  action: (settle: () => void) => Promise<T>, operation?: string, pin?: () => void): Promise<T> {
  if (!privateRef(ref)) {
    pin?.();
    return action(() => {});
  }
  effectCheckpoint();
  // A failed step resumes the same admission, but sibling calls and new runs
  // retain independent protection. Ambiguous effects never expire by age.
  const operationId = operation ?? effectOperationId(JSON.stringify(["torrent-use", ref.clientId, ref.infoHash])) ?? randomUUID();
  const token = pin ? repo.transaction(() => {
    const admitted = admitTorrentUse(repo, ref, operationId);
    pin();
    return admitted;
  }) : admitTorrentUse(repo, ref, operationId);
  let settled = false;
  const settle = () => {
    effectCheckpoint();
    finishTorrentUse(repo, ref, token);
    settled = true;
  };
  const result = await action(settle);
  if (!settled) settle();
  return result;
}

/** Serialize prepare/add/bind, not the download itself. Retirement admission alone is not a mutex. */
export async function withTorrentRegistration<T>(repo: Parameters<typeof admitTorrentUse>[0], ref: TorrentRecordRef,
  action: () => Promise<T>): Promise<T> {
  return withRegistrationLock(ref, () => withTorrentUse(repo, ref, action));
}

export function withRegistrationLock<T>(ref: TorrentRecordRef, action: () => Promise<T>) {
  const key = JSON.stringify([ref.clientId, ref.infoHash]);
  return withKeyedMutex({ kind: "registration", key }, action);
}

export function withDatabaseTorrentUse<T>(db: Database, beforeWrite: () => void, ref: TorrentRecordRef,
  action: (settle: () => void) => Promise<T>, identity?: string, pin?: () => void) {
  const key = identity && [identity, ref.clientId, ref.infoHash];
  const operation = key ? runEffectId(key) ?? manualEffectId(key) : undefined;
  return withTorrentUse(store(db, beforeWrite), ref, action, operation, pin);
}
