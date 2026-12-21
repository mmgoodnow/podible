import type { AcquisitionTransferSample } from "../runtime/acquisition-transfer-contracts";

type Session = { id: number; userId: number; expiresAt: string | null };
type Viewer = {
  id: number;
  userId: number;
  current(): Session | null;
};
type Changes = {
  viewer: Viewer | null;
  changes?: (signal: AbortSignal) => AsyncIterable<{ type: "change" }>;
};
type Transfer = {
  viewer: Viewer | null;
  canWatch(): boolean;
  samples(authorized: () => boolean, signal: AbortSignal): AsyncIterable<{ sample: AcquisitionTransferSample | null }>;
};

function live(viewer: Viewer | null): boolean {
  if (!viewer) return false;
  const session = viewer.current();
  return !!session && session.id === viewer.id && session.userId === viewer.userId &&
    (session.expiresAt === null || Date.parse(session.expiresAt) > Date.now());
}

async function* invalidations(changes: NonNullable<Changes["changes"]>, authorized: () => boolean, signal: AbortSignal) {
  // An idle subscriber must release its listener even if there is no next change.
  const revoked = new AbortController();
  const stop = AbortSignal.any([signal, revoked.signal]);
  const timer = setInterval(() => {
    try {
      if (!authorized()) revoked.abort();
    } catch {
      revoked.abort();
    }
  }, 15_000);
  timer.unref();
  try {
    for await (const change of changes(stop)) {
      if (stop.aborted || !authorized()) return;
      yield change;
    }
  } finally {
    clearInterval(timer);
    revoked.abort();
  }
}

export const acquisitionStreams = {
  changes({ viewer, changes }: Changes, signal: AbortSignal) {
    if (!live(viewer)) return "signed-out" as const;
    if (!changes) return "unavailable" as const;
    return invalidations(changes, () => live(viewer), signal);
  },
  transfer({ viewer, canWatch, samples }: Transfer, signal: AbortSignal) {
    if (!live(viewer)) return "signed-out" as const;
    if (!canWatch()) return "forbidden" as const;
    // The sampler checks this before requesting a read and again after shared IO.
    return samples(() => live(viewer) && canWatch(), signal);
  },
};
