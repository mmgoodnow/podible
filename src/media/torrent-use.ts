import type { LibraryStore } from "../db/library-store";
import type { RegistrationJournal, RegistrationRef } from "@podible/lifecycle/registration";
import { settleObservedAdd } from "@podible/engine/parts";
import type { TorrentRef } from "./torrent-client";
import { withKeyedMutex } from "../runtime/keyed-mutex";
import { effectCheckpoint, manualEffectId, runEffectId } from "../runtime/execution-effects";

export type AdmissionStore = Pick<LibraryStore, "transaction"> & {
  readonly registrations: Pick<RegistrationJournal, "admit" | "assertWritable" | "release" | "settleAdd">;
};

export function reservedAddId(ref:RegistrationRef, admission:string) {
  const key = [admission,ref.clientId,ref.infoHash];
  return runEffectId(key) ?? manualEffectId(key);
}

/** Caller holds the registration mutex. Only the matching successful binding
 * transaction can release an add whose daemon acknowledgement may be lost. */
export function downloadAddId(ref: RegistrationRef, owner: string, acquisitionId: number, location: string) {
  const key = ["download-add", owner, acquisitionId, ref.clientId, ref.infoHash, location];
  return runEffectId(key) ?? manualEffectId(key);
}

// Observe outside SQLite. Publish the binding, advance the operation and
// release only this dispatch's protection in one synchronous transaction.
export function settleRegistration<T>(store:AdmissionStore, key:RegistrationRef, observed:TorrentRef|null, input:{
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

export function withRegistrationLock<T>(ref: RegistrationRef, action: () => Promise<T>) {
  const key = JSON.stringify([ref.clientId, ref.infoHash]);
  return withKeyedMutex({ kind: "registration", key }, action);
}
