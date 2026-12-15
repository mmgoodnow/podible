import { pauseIfUnneeded, resumeDownload, type DownloadClaim } from "../media/transfer-controls";
import { sealCanonicalDownload } from "../media/canonical-download";
import type { TorrentClient } from "../media/torrent-client";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import { advanceDownloadProgress, downloadComplete, downloadDeadline, DOWNLOAD_STALL_MS, assertDownloadObservation, downloadPollDecision,
  type DownloadProgress } from "../media/download-lifecycle";
import { durableStep, type WorkerContext } from "./context";
import { currentEffects, effectPhase, effectPhaseReceipt } from "../runtime/execution-effects";

type SavedProgress = { progress: DownloadProgress; offline: boolean };
export type TransferWait = {
  begin(name: string, ref: TorrentRef, location: DownloadLocation): SavedProgress | undefined;
  park(saved: SavedProgress, delay: number): never;
};

type DownloadWatch = {
  ref: TorrentRef;
  location: DownloadLocation;
  observe: () => Promise<TorrentSnapshot | null>;
  onObservation?: (seen: TorrentSnapshot) => void;
  isComplete?: (seen: TorrentSnapshot) => boolean;
  resume?: () => Promise<unknown>;
  resumeWhenStable?: () => Promise<unknown>;
  stallMs?: number;
  pollMs?: number;
  // A sibling pack has an initial observation and historically polls after sleeping.
  initial?: TorrentSnapshot;
  initialProgress?: (seen: TorrentSnapshot) => DownloadProgress | undefined;
  legacyPoll?: (value: unknown) => { seen: TorrentSnapshot; action: "continue" | "recover" } | undefined;
};

export async function waitForTorrentCompletion(ctx: Pick<WorkerContext, "execution" | "transferWait" | "downloadNetworkAvailable"> & Partial<Pick<WorkerContext, "getSettings">>,
  name: string, watch: DownloadWatch) {
  const { execution } = ctx;
  const events = execution?.armCompletion && watch.ref.clientId !== "legacy-rtorrent";
  const stallMs = watch.stallMs ?? DOWNLOAD_STALL_MS;
  if (execution && ctx.transferWait) throw new Error("Conflicting transfer owners");
  const prior = ctx.transferWait?.begin(name, watch.ref, watch.location);
  let progress = prior?.progress;
  let offline = prior?.offline ?? false;
  for (let index = 0; ; index++) {
    const slot = `${name}:completion:${index}`;
    const poll = watch.initial ? `${name}:observe:${index - 1}` : `${name}:poll:${index}`;
    const inspect = events ? `${slot}:inspect` : poll;
    const clear = () => { if (events) execution.clearCompletion!(slot); };
    const raw = !ctx.transferWait && !events && index === 0 && watch.initial ? watch.initial : await durableStep(ctx, inspect, async () => {
      execution?.assertActive();
      if (events) execution.armCompletion!(slot, "torrent:" + watch.ref.nativeId.toLowerCase());
      try {
        const snapshot = await watch.observe();
        execution?.assertActive();
        if (!snapshot) return null;
        // Validate inside the step so a retry reads the client again.
        assertDownloadObservation(snapshot, watch.ref, watch.location);
        watch.onObservation?.(snapshot);
        return snapshot;
      } catch (error) {
        clear();
        throw error;
      }
    });
    const legacy = !events && raw ? watch.legacyPoll?.(raw) : undefined;
    const seen = legacy?.seen ?? raw;
    if (!seen) { clear(); return { complete: false, seen }; }
    // Initial pack observations and replayed results bypass the inspection callback.
    assertDownloadObservation(seen, watch.ref, watch.location);
    const complete = downloadComplete(seen) && (!watch.isComplete || watch.isComplete(seen));
    if (complete || seen.seedOnly || seen.integrityError || legacy?.action === "recover") {
      clear();
      return { complete, seen };
    }
    const next = advanceDownloadProgress(seen, progress ?? watch.initialProgress?.(seen));
    progress = next;
    let remaining = downloadDeadline(progress, stallMs) - next.now;
    if (legacy?.action === "continue") remaining = Infinity;
    if (offline || remaining <= 0) {
      const online = !ctx.downloadNetworkAvailable ||
        await durableStep(ctx, `${inspect}:online`, ctx.downloadNetworkAvailable);
      if (online && !offline) { clear(); return { complete: false, seen }; }
      // Outage time is not evidence against this release. Give peers a fresh
      // window to reconnect before considering replacement.
      offline = !online;
      progress = advanceDownloadProgress(seen);
      remaining = offline ? 60_000 : downloadDeadline(progress, stallMs) - next.now;
    }
    const start = seen.state === "inactive" ? watch.resume : seen.state === "checking" ? watch.resumeWhenStable : undefined;
    if (start && !offline) await durableStep(ctx, events ? `${slot}:resume` : `${name}:resume:${index}`, start);
    ctx.transferWait?.park({ progress, offline }, Math.min(60_000, remaining));
    if (events) {
      await execution.waitForCompletion!(slot, Math.min(60_000, remaining));
    } else {
      const interval = watch.pollMs ?? downloadPollDecision(seen, ctx.getSettings?.().polling.rtorrentMs ?? 5000).pollMs;
      const delay = offline ? remaining : Math.min(interval, remaining);
      if (execution) await execution.sleep(`${name}:wait:${index}`, delay);
      else await Bun.sleep(delay);
    }
  }
}

export async function publishWhenVerified(ctx: Pick<WorkerContext, "execution" | "onPlexChange">, prefix: string, input: {
  section: string; timing?: { plexAttempts?: number; plexRetryMs?: number };
  attempt(scan: boolean, pendingIsExpected: boolean): Promise<boolean>;
  assertActive(): void;
  isStaged(): boolean;
  failure: string;
}) {
  if (ctx.execution?.armCompletion)
    return waitForPlexPublication(ctx, prefix, input.section, scan => input.attempt(scan, true));
  if (!ctx.execution && ctx.onPlexChange) {
    const interval = Math.max(1, input.timing?.plexRetryMs ?? 5000);
    const deadline = Date.now() + Math.max(0, (input.timing?.plexAttempts ?? 120) - 1) * interval;
    const signal = currentEffects()?.signal;
    let scanAt = 0;
    for (;;) {
      input.assertActive();
      signal?.throwIfAborted();
      // Subscribe before checking. A notification only invalidates the last
      // observation; neither it nor a successful scan proves the exact path.
      const wake = Promise.withResolvers<void>();
      const notify = () => wake.resolve();
      const unsubscribe = ctx.onPlexChange(input.section, notify);
      signal?.addEventListener("abort", notify, { once: true });
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const now = Date.now();
        const scan = now >= scanAt;
        if (await input.attempt(scan, true)) return;
        if (scan && input.isStaged()) scanAt = now + 30_000;
        if (now >= deadline) throw new Error(input.failure);
        timer = setTimeout(notify, Math.max(0, Math.min(interval, deadline - Date.now())));
        await wake.promise;
      } finally {
        clearTimeout(timer);
        unsubscribe();
        signal?.removeEventListener("abort", notify);
      }
    }
  }
  for (let scan = 0; ; scan++) {
    const published = await durableStep(ctx, `${prefix}:publish:${scan}`, async () => {
      try {
        if (await input.attempt(true, false)) return true;
      } catch (error) {
        input.assertActive();
        if (!input.isStaged()) throw error;
      }
      // A false checkpoint on the final attempt would replay forever, even
      // when a retry comes after Plex has caught up.
      if (scan + 1 >= (input.timing?.plexAttempts ?? 120)) throw new Error(input.failure);
      return false;
    });
    if (published) return;
    // Old movie runs may already have checkpointed false on their last scan.
    if (scan + 1 >= (input.timing?.plexAttempts ?? 120)) {
      await durableStep(ctx, `${prefix}:publish:recheck`, async () => {
        if (!await input.attempt(true, false)) throw new Error(input.failure);
        return true;
      });
      return;
    }
    const delay = input.timing?.plexRetryMs ?? 5000;
    if (ctx.execution) await ctx.execution.sleep(`${prefix}:plex-wait:${scan}`, delay);
    else await Bun.sleep(delay);
  }
}

export async function waitForPlexPublication(ctx: Pick<WorkerContext, "execution">, prefix: string, section: string,
  publish: (scan: boolean) => Promise<boolean>) {
  const execution = ctx.execution!;
  const deadline = await durableStep(ctx, `${prefix}:plex-deadline`, () => Date.now() + 10 * 60_000);
  let timedOut = false;
  for (let wake = 0; ; wake++) {
    const slot = `${prefix}:plex-publication:${wake}`;
    const result = await durableStep(ctx, slot, async () => {
      effectPhase("publication:arm");
      execution.armCompletion!(slot, "plex:" + section);
      const published = await publish(!timedOut && wake <= 1);
      return { published, remaining: Math.max(0, deadline - Date.now()), phases: effectPhaseReceipt() };
    });
    if (result.published) { execution.clearCompletion!(slot); return; }
    if (timedOut || !result.remaining)
      throw new Error("Plex did not verify the exact media before the scan deadline; existing media remains selected");
    timedOut = !await execution.waitForCompletion!(slot, result.remaining);
  }
}

// An attachment may be shared even when the original add was exclusive.
// pauseIfUnneeded checks for new consumers under the registration lock.
export async function finishAttachedDownload(
  ctx: Pick<WorkerContext, "execution" | "transferWait" | "downloadNetworkAvailable" | "onAcquisitionChange">,
  prefix: string,
  input: {
    client: TorrentClient;
    claim: DownloadClaim & { records: { observeDownload(id: number, seen: TorrentSnapshot): void } };
    contentRoot: string;
    sourceRoot: string;
    stallStep: "stall" | "retain-stalled";
    stallMs?: number;
    pollMs?: number;
    shared?: boolean;
    guardedResume?: () => Promise<unknown>;
  },
) {
  const { claim, client, shared } = input;
  const { ref, location, assertActive } = claim;
  const resume = shared ? undefined : input.guardedResume ?? (() => resumeDownload(client, claim));
  const { complete, seen } = await waitForTorrentCompletion(ctx, prefix, {
    ref, location, stallMs: input.stallMs, pollMs: input.pollMs,
    observe: () => { assertActive(); return client.inspect(ref); },
    onObservation: observed => {
      assertActive();
      claim.records.observeDownload(claim.downloadId, observed);
      ctx.onAcquisitionChange?.();
    },
    resume,
    resumeWhenStable: !input.guardedResume && client.resumeWhenStable ? resume : undefined,
  });
  if (!complete) {
    // Replacement alone never grants control over a shared or seed-only registration.
    if (seen && !shared && !seen.seedOnly)
      await durableStep(ctx, `${prefix}:${input.stallStep}`, () => pauseIfUnneeded(client, { ...claim, observed: seen }));
    return false;
  }
  await durableStep(ctx, `${prefix}:seal-download`, async () => {
    await sealCanonicalDownload(input.contentRoot, input.sourceRoot, client, ref, assertActive);
    return { phases: effectPhaseReceipt() };
  });
  return true;
}
