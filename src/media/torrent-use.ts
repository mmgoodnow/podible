import type { Database } from "bun:sqlite";
import { settleObservedAdd } from "@podible/engine/parts";
import type { BooksRepo } from "../repo";
import type { TorrentRef } from "./torrent-client";
import { withKeyedMutex } from "../runtime/keyed-mutex";
import { effectCheckpoint, manualEffectId, runEffectId } from "../runtime/execution-effects";
import { assertTorrentDatabaseWritable, type TorrentRecordRef } from "./torrent-retirement-admission";

const privateRef = (ref: TorrentRecordRef) => /^transmission:[a-f0-9-]{36}$/.test(ref.clientId);

/** Repository guard; called inside the same transaction as publishing a new binding. */
export function assertTorrentUseWritable(db: Database, ref: TorrentRecordRef) {
  if (privateRef(ref)) assertTorrentDatabaseWritable(db, ref);
}

export type AdmissionStore = Pick<BooksRepo,"transaction"|"registrations">;

export function reservedAddId(ref:TorrentRecordRef, admission:string) {
  const key = [admission,ref.clientId,ref.infoHash];
  return runEffectId(key) ?? manualEffectId(key);
}

/** Caller holds the registration mutex. Only the matching successful binding
 * transaction can release an add whose daemon acknowledgement may be lost. */
export function downloadAddId(ref: TorrentRecordRef, owner: string, acquisitionId: number, location: string) {
  const key = ["download-add", owner, acquisitionId, ref.clientId, ref.infoHash, location];
  return runEffectId(key) ?? manualEffectId(key);
}

// Observe outside SQLite. Publish the binding, advance the operation and
// release only this dispatch's protection in one synchronous transaction.
export function settleRegistration<T>(store:AdmissionStore, key:TorrentRecordRef, observed:TorrentRef|null, input:{
  operationId:string;
  token?:string;
  requirePriorHold?:boolean;
  bind(ref:TorrentRef):T;
  acknowledge?(binding:T|null):void;
}) {
  return store.transaction(() => {
    effectCheckpoint();
    return settleObservedAdd({clientId:key.clientId,nativeId:key.infoHash},observed,input.bind,result => {
      input.acknowledge?.(result.kind === "bound" ? result.binding : null);
      effectCheckpoint();
      if (input.token) store.registrations.release(key,input.token);
      else store.registrations.settleAdd(key,input.operationId,result.kind === "bound" && !!input.requirePriorHold);
    });
  });
}

export function withRegistrationLock<T>(ref: TorrentRecordRef, action: () => Promise<T>) {
  const key = JSON.stringify([ref.clientId, ref.infoHash]);
  return withKeyedMutex({ kind: "registration", key }, action);
}
