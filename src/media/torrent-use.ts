import type { RegistrationRef } from "@podible/lifecycle/registration";
import { withKeyedMutex } from "../runtime/keyed-mutex";

export function withRegistrationLock<T>(ref: RegistrationRef, action: () => Promise<T>) {
  const key = JSON.stringify([ref.clientId, ref.infoHash]);
  return withKeyedMutex({ kind: "registration", key }, action);
}
