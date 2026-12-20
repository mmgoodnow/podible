import { log } from "@podible/application/capabilities";
import { ownsMaintenance, type Maintenance, type Stores } from "../runtime/capabilities";
import { z } from "zod";
import type { JobRow } from "../app-types";
import { boundedStewardshipFetch, TorrentStewardship, type StewardshipAdapters } from "./torrent-stewardship";
import { processTorrentRetirements } from "./torrent-retirement-worker";
import { processOptimisticCrossSeeds, reconcileTvCrossSeedCoverage, type SeedMonitor, type CrossSeedMonitorAdapters } from "./cross-seed-monitor";
import { readTransmissionIdentity } from "./managed-transmission";
import { TransmissionRpc } from "./transmission-client";
import { trackerRotationRoots } from "./tracker-rotation";

const payloadSchema = z.object({ operationId: z.string().uuid().optional() }).strict();

/** Parent registers torrent_stewardship_collect and owns the execution lifecycle. */
type StewardshipStores = Stores<"trackerAnnounces"> & Pick<Parameters<typeof processTorrentRetirements>[0], "repo"> &
  { readonly repo: ConstructorParameters<typeof TorrentStewardship>[0] };

export async function processStewardshipCollection(ctx: StewardshipStores & SeedMonitor & Maintenance<"id" | "key" | "reserve">, job: JobRow,
  adapters: StewardshipAdapters & { optimistic?: CrossSeedMonitorAdapters } = {}): Promise<"done"> {
  if (!ownsMaintenance(ctx)) throw new Error("Torrent stewardship collection requires durable execution");
  const payload = payloadSchema.parse(JSON.parse(job.payload_json ?? "{}"));
  const active = () => { ctx.assertOperationActive(); adapters.assertActive?.(); };
  adapters.assertActive?.();
  const provider = ctx.repo.trackerAnnounces.pendingProvider();
  if (provider) {
    try {
      const identity = readTransmissionIdentity();
      const rpc = new TransmissionRpc({ url: "http://127.0.0.1:9091/transmission/rpc", username: identity.username,
        password: identity.password, timeoutMs: 5000, fetcher: boundedStewardshipFetch });
      const result = await ctx.repo.trackerAnnounces.reconcile(provider, {
        rpc, clientId: `transmission:${identity.id}`, roots: trackerRotationRoots(ctx.getSettings()),
      });
      active();
      if (!result) ctx.repo.trackerAnnounces.defer(provider);
      else if (result.cached || result.registered) log(ctx,
        `[stewardship] Rotated tracker announces: cache=${result.cached} registrations=${result.registered}`);
    } catch {
      active();
      ctx.repo.trackerAnnounces.defer(provider);
      log(ctx, "[stewardship] Tracker announce rotation deferred; will retry on the next collection.");
    }
  }
  const operationId = payload.operationId ?? ctx.maintenance.id("collect");
  active();
  const result = await new TorrentStewardship(ctx.repo, { ...adapters, assertActive: active }).collect({ operationId });
  active();
  if (result.unavailableReason)
    log(ctx, `[stewardship] ${result.unavailableReason} Observation will retry on the next scheduled collection.`);
  await processTorrentRetirements(ctx, job, { source: result.source, offset: result.offset }, adapters.retirement ?? {});
  await processOptimisticCrossSeeds(ctx, adapters.optimistic);
  await reconcileTvCrossSeedCoverage(ctx);
  return "done";
}
