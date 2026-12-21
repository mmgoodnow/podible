import { drainBlocker } from "./src/runtime/drain-blocker";
import { drainedExit, handoffFence } from "./src/runtime/handoff";
import { configDir, ensureConfigDir, booksDbPath, port } from "./src/config";
import { openDatabase } from "./src/db";
import { bindProbeCache } from "./src/media/probe-cache";
import { createPodibleFetchHandler } from "./src/http";
import { linkedFamilies } from "./src/media/formats";
import { bindCatalogs } from "./src/runtime/family-host";
import { decodePlexTokenExpiry, pingPlexOwnerToken } from "./src/plex";
import { renewPlexOwnerToken } from "./src/plex-owner";
import { settings } from "./src/runtime/persistence/accounts";
import { BackgroundWorker } from "./src/runtime/background-worker";
import { AcquisitionEvents, acquisitionEventsPath, acquisitionTransferPath } from "./src/runtime/acquisition-events";
import { readAutobrrConfig, reconcileAutobrrWebhook, refreshAutobrrDownloadOrigins, type AutobrrConfig } from "./src/media/autobrr";
import type { HTMLBundle } from "bun";

export async function startServer(frontend?: HTMLBundle) {
  const startTime = Date.now();

  await ensureConfigDir();
  const fence = handoffFence(configDir);
  if (fence.requested()) throw new Error("Application held for handoff");
  const db = openDatabase(booksDbPath);
  let server: ReturnType<typeof Bun.serve> | undefined;
  let stopping = false;
  let draining = false;
  let requests = 0;
  let checkDrain: ReturnType<typeof setInterval> | undefined;
  let plexRenewalTimer: ReturnType<typeof setInterval> | undefined;
  const plexLifetime = new AbortController();
  let autobrrTimer: ReturnType<typeof setTimeout> | undefined;
  const autobrrLifetime = new AbortController();
  const acquisitionEvents = new AcquisitionEvents();
  const background = new BackgroundWorker({ databasePath: booksDbPath, onAcquisitionChange: () => acquisitionEvents.notify(), onFailure: error => {
    console.error("[background] execution worker failed", error.message);
    void shutdown(1);
  } });
  async function shutdown(exitCode = 0): Promise<void> {
    if (stopping) return;
    stopping = true;
    clearInterval(checkDrain);
    clearInterval(plexRenewalTimer);
    plexLifetime.abort();
    clearTimeout(autobrrTimer);
    autobrrLifetime.abort();
    acquisitionEvents.close();
    const deadline = setTimeout(() => process.exit(1), 8_000);
    deadline.unref();
    try {
      const [, result] = await Promise.all([server?.stop(), background.stop()]);
      if (result.forced) console.warn("[background] worker terminated after shutdown deadline; durable leases will recover work");
      if (exitCode === drainedExit && (result.forced || requests || drainBlocker(db))) exitCode = 1;
      bindProbeCache();
      db.close();
      clearTimeout(deadline);
      process.exit(exitCode);
    } catch {
      console.error("[background] shutdown incomplete; exiting without starting another engine");
      process.exit(1);
    }
  }
  const onSignal = () => void shutdown();
  process.on("SIGINT", onSignal);
  process.on("SIGTERM", onSignal);
  try {
    await background.start();
    if (stopping) throw new Error("Server stopped during background startup");
    let autobrr: AutobrrConfig | undefined;
    try {
      autobrr = readAutobrrConfig(process.env) ?? undefined;
    } catch (error) {
      console.warn("[autobrr] " + (error as Error).message + "; RSS remains enabled");
    }
    const fetchHandler = createPodibleFetchHandler(db, startTime, undefined, {
      autobrr, acquisitionEvents, itemServices: bindCatalogs(linkedFamilies),
    });
    const config = settings(db);
    const current = config.ensureSettings();
    const getSettings = config.ensureSettings.bind(config);
    const getJsonState = config.getJsonState.bind(config);
    const setJsonState = config.setJsonState.bind(config);
    bindProbeCache({ getJsonState, setJsonState });
    const owner = {
      getSettings, getJsonState, setJsonState,
      transaction: config.transaction.bind(config),
      updateSettings: config.updateSettings.bind(config),
    };

    let lastLegacyPing = 0;
    async function maintainPlexOwnerToken(): Promise<void> {
      const signal = AbortSignal.any([plexLifetime.signal, AbortSignal.timeout(15_000)]);
      try {
        const settings = getSettings();
        const token = settings.auth.plex.ownerToken;
        if (!token) return;
        if (decodePlexTokenExpiry(token).expSeconds === null) {
          if (Date.now() - lastLegacyPing < 24 * 60 * 60_000) return;
          lastLegacyPing = Date.now();
          const ok = await pingPlexOwnerToken(settings, signal);
          if (!ok && !plexLifetime.signal.aborted) console.warn("[plex] legacy owner token check failed");
          return;
        }
        const result = await renewPlexOwnerToken(owner, signal);
        if (result === "renewed") console.log("[plex] owner token renewed");
        if (result === "relink-needed") console.warn("[plex] owner token has no renewal key; sign in again as the Plex owner");
      } catch {
        if (!plexLifetime.signal.aborted) console.warn("[plex] owner token renewal failed; will retry");
      }
    }
    void maintainPlexOwnerToken();
    plexRenewalTimer = setInterval(() => void maintainPlexOwnerToken(), 60 * 60_000);

    server = Bun.serve({
      port,
      idleTimeout: 60,
      ...(frontend
        ? {
            routes: {
              "/": frontend,
              "/library": frontend,
              "/add": frontend,
              "/book/:bookId": frontend,
              "/series": frontend,
              "/author": frontend,
              "/movies": frontend,
              "/movies/:id": frontend,
              "/requests": frontend,
              "/requests/:id": frontend,
              "/tv/:id": frontend,
              "/tv/requests/:id": frontend,
              "/tv/library/:id": frontend,
              "/recovery": frontend,
              "/stewardship": frontend,
              "/tv-retention": frontend,
              "/movie-dual-write": frontend,
            },
            development: { hmr: true, console: true },
          }
        : { development: false }),
      fetch: async (request, httpServer) => {
        if (draining) return new Response("Library maintenance", { status: 503, headers: { "Retry-After": "60" } });
        if (stopping || background.state !== "ready") return new Response("Background execution unavailable", { status: 503 });
        if (request.method === "GET" && [acquisitionEventsPath, acquisitionTransferPath].includes(new URL(request.url).pathname)) httpServer.timeout(request, 0);
        requests++;
        try { return await fetchHandler(request); }
        finally { requests--; }
      },
    });
    if (autobrr) {
      const config = autobrr;
      let previous: string | undefined;
      async function register() {
        let status: string;
        let delay: number;
        try {
          await Promise.all([
            reconcileAutobrrWebhook(config, fetch, autobrrLifetime.signal),
            refreshAutobrrDownloadOrigins(config, getSettings().prowlarr, fetch, autobrrLifetime.signal),
          ]);
          status = "Release webhook registered";
          delay = 5 * 60_000;
        } catch (error) {
          const detail = error instanceof Error && /^(Autobrr notification API returned HTTP \d{3}|Conflicting Podible notification in autobrr|Autobrr Prowlarr download origin discovery is unavailable)$/.test(error.message)
            ? error.message : "Could not reconcile the release webhook";
          status = detail + "; retrying, RSS remains enabled";
          delay = 60_000;
        }
        if (autobrrLifetime.signal.aborted) return;
        if (status !== previous) console.log("[autobrr] " + status);
        previous = status;
        autobrrTimer = setTimeout(() => void register(), delay);
        autobrrTimer.unref();
      }
      void register();
    }

    let lastBlocker: string | null = null;
    checkDrain = setInterval(() => {
      try {
        draining = fence.requested();
        if (!draining) { lastBlocker = null; return; }
        const { draining: paused, activeEffects, reservations } = background.diagnostics;
        const blocker = requests || !paused || activeEffects || reservations
          ? "active work" : drainBlocker(db);
        if (blocker !== lastBlocker && blocker) console.log("[handoff] waiting for " + blocker);
        lastBlocker = blocker;
        if (!blocker && background.state === "ready") void shutdown(drainedExit);
      } catch {
        draining = true;
        if (lastBlocker !== "error") console.error("[handoff] cannot verify drain; not confirming closure");
        lastBlocker = "error";
      }
    }, 1000);
    const localBase = `http://localhost${server.port === 80 ? "" : `:${server.port}`}`;
    console.log(`Podible backend listening on ${localBase}`);
    console.log(`Library root: ${current.libraryRoot}`);
    console.log(`RPC endpoint: ${localBase}/rpc`);
    console.log(`Home: ${localBase}/`);
    return server;
  } catch (error) {
    clearInterval(plexRenewalTimer);
    plexLifetime.abort();
    clearTimeout(autobrrTimer);
    autobrrLifetime.abort();
    process.off("SIGINT", onSignal);
    process.off("SIGTERM", onSignal);
    await server?.stop();
    await background.stop();
    acquisitionEvents.close();
    bindProbeCache();
    db.close();
    throw error;
  }
}

if (import.meta.main) await startServer();
