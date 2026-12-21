import type { AcquisitionTransferSample, AcquisitionTransferScope } from "../runtime/acquisition-transfer-contracts";

type Changes = {
  signedIn(): boolean;
  changes?: (revoked: AbortSignal) => AsyncIterable<{ type: "change" }>;
};
type Transfer = {
  signedIn(): boolean;
  canWatch(): boolean;
  samples(): AsyncIterable<{ sample: AcquisitionTransferSample | null }>;
};

async function* invalidations(changes: NonNullable<Changes["changes"]>, authorized: () => boolean) {
  // An idle subscriber must release its listener even if there is no next change.
  const revoked = new AbortController();
  const timer = setInterval(() => {
    try {
      if (!authorized()) revoked.abort();
    } catch {
      revoked.abort();
    }
  }, 15_000);
  timer.unref();
  try {
    for await (const change of changes(revoked.signal)) {
      if (revoked.signal.aborted || !authorized()) return;
      yield change;
    }
  } finally {
    clearInterval(timer);
    revoked.abort();
  }
}


export const acquisitionStreams = {
  changes({ signedIn, changes }: Changes, _input: undefined) {
    if (!signedIn()) return "signed-out" as const;
    if (!changes) return "unavailable" as const;
    return invalidations(changes, signedIn);
  },
  transfer({ signedIn, canWatch, samples }: Transfer, _scope: AcquisitionTransferScope) {
    if (!signedIn()) return "signed-out" as const;
    if (!canWatch()) return "forbidden" as const;
    return samples();
  },
};
