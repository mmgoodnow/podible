import { inspectPinnedDownload, type PinnedDownload } from "../media/transfer-manager";
import type { TorrentRef } from "../media/torrent-client";
import { settleRegistration, withRegistrationLock } from "../media/torrent-use";

export type RegistrationCheck = {
  identity: { clientId:string; infoHash:string };
  validate(): void;
  operationId:string;
  requirePriorHold?:boolean;
  pinned(): PinnedDownload | Promise<PinnedDownload>;
  bind(ref:TorrentRef): number | string;
  acknowledge?(binding:number|string|null):void;
};

// A definite absence is a result; a timeout is not. Bind and acknowledge
// under the same lease and lock even when the request was withdrawn.
export function reconcileRegistration(
  store: Parameters<typeof settleRegistration>[0],
  check: RegistrationCheck,
  withdrawal?: { assertCurrent(): void; cancel(settle: () => void): void },
) {
  const { identity, validate } = check;
  function guard() {
    validate();
    withdrawal?.assertCurrent();
  }
  return withRegistrationLock(identity, async () => {
    guard();
    const pin = await check.pinned();
    if (pin.client.id !== identity.clientId || pin.metadata.infoHash !== identity.infoHash)
      throw Error("Registration changed during settlement");
    const seen = await inspectPinnedDownload(pin, guard);
    const settle = () => {
      guard();
      settleRegistration(store, identity, seen?.ref ?? null, {
        operationId: check.operationId, requirePriorHold: check.requirePriorHold ?? true,
        bind: ref => check.bind(ref), acknowledge: binding => check.acknowledge?.(binding),
      });
    };
    if (withdrawal) withdrawal.cancel(settle);
    else store.transaction(settle);
    return "parked" as const;
  });
}
