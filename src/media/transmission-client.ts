import { createHash } from "node:crypto";
import path from "node:path";
import { closeSync, fsyncSync, openSync, unlinkSync } from "node:fs";
import { currentEffects } from "../runtime/execution-effects";
import { z } from "zod";
import { settledSeed } from "@podible/engine/observation";
import { inspectMetainfo } from "./metainfo";
import type { TorrentManifest } from "./torrent-client";
import { persistSeedOnlyIntent, readSeedOnlyIntent } from "./seed-only-state";
import { TorrentNotFoundError } from "./torrent-client";
import type {
  TorrentClient,
  TorrentGuard,
  TorrentRef,
  DownloadLocation,
  TorrentSnapshot,
} from "./torrent-client";

export function transmissionState(status: number): TorrentSnapshot["state"] {
  switch (status) {
    case 0: return "inactive";
    case 1: case 2: return "checking";
    case 3: case 4: return "downloading";
    case 5: case 6: return "seeding";
    default: throw new Error("Unknown torrent engine state");
  }
}

export function completeTransmissionSeed(row: {
  status:number; error:number; leftUntilDone:number;
  totalSize?:number; sizeWhenDone?:number; haveValid?:number; haveUnchecked?:number;
}) {
  return settledSeed(transmissionState(row.status), row.error !== 3 && row.leftUntilDone === 0 &&
    !!row.totalSize && row.haveValid === row.totalSize && row.sizeWhenDone === row.totalSize && row.haveUnchecked === 0);
}

export class TransmissionRpc {
  private sessionId = "";
  constructor(
    private options: {
      url: string;
      username: string;
      password: string;
      fetcher?: typeof fetch;
      timeoutMs?: number;
    },
  ) {}
  async call(
    method: string,
    args: Record<string, unknown> = {},
    guarded = false,
  ): Promise<Record<string, unknown>> {
    for (let attempt = 0; attempt < 3; attempt++) {
      let response: Response;
      try {
        response = await (this.options.fetcher ?? fetch)(this.options.url, {
          method: "POST",
          redirect: "error",
          signal: AbortSignal.any([AbortSignal.timeout(this.options.timeoutMs ?? 15_000),
            ...(currentEffects() ? [currentEffects()!.signal] : [])]),
          headers: {
            "Content-Type": "application/json",
            "X-Transmission-Session-Id": this.sessionId,
            Authorization: `Basic ${Buffer.from(`${this.options.username}:${this.options.password}`).toString("base64")}`,
          },
          body: JSON.stringify({ method, arguments: args }),
        });
      } catch {
        currentEffects()?.signal.throwIfAborted();
        throw new Error("Private torrent engine is unavailable");
      }
      if (response.status === 409) {
        const session = response.headers.get("X-Transmission-Session-Id");
        await response.body?.cancel();
        if (!session)
          throw new Error("Torrent engine omitted its session handshake");
        this.sessionId = session;
        if (guarded) throw Error("Session changed; re-observe before torrent control");
        continue;
      }
      if (!response.ok)
        throw new Error(
          `Private torrent engine returned HTTP ${response.status}`,
        );
      const result = z
        .object({
          result: z.string(),
          arguments: z.record(z.string(), z.unknown()).optional(),
        })
        .parse(await response.json());
      if (result.result !== "success")
        throw new Error(`Torrent engine rejected ${method}`);
      return result.arguments ?? {};
    }
    throw new Error("Torrent engine session handshake did not converge");
  }
}
const torrentSchema = z.object({
  hashString: z.string(),
  id: z.number().int().optional(),
  addedDate: z.number().int().optional(),
  downloadDir: z.string(),
  labels: z.array(z.string()),
  status: z.number().int(),
  leftUntilDone: z.number().nonnegative(),
  sizeWhenDone: z.number().nonnegative(),
  rateDownload: z.number().nonnegative(),
  error: z.number(),
  errorString: z.string(),
  files: z.array(
    z.object({ name: z.string(), length: z.number().nonnegative() }),
  ),
  fileStats: z.array(z.object({ wanted: z.boolean() })).optional(),
  totalSize: z.number().nonnegative().optional(),
  haveValid: z.number().nonnegative().optional(),
  haveUnchecked: z.number().nonnegative().optional(),
  downloadedEver: z.number().int().nonnegative().optional(),
  doneDate: z.number().int().optional(),
});
function matchesManifest(row: z.infer<typeof torrentSchema>, files: TorrentManifest) {
  return row.files.length === files.length && row.files.every((file,index) =>
    file.name === files[index]!.path && file.length === files[index]!.size);
}

const SEED_ONLY_LABEL = "Podible Seed Only";
export class TransmissionAdapter implements TorrentClient {
  get id() {
    return this.options.clientId;
  }
  get capabilities() { return {
    pausedAdd: true,
    recheck: true,
    derivedLayouts: true,
    metainfoVersions: [1],
    readOnlySeeding: Boolean(this.options.seedOnlyIntentDirectory),
    canonicalDownloads: Boolean(this.options.seedOnlyIntentDirectory),
    optimisticSeeding: Boolean(this.options.seedOnlyIntentDirectory),
  } as const; }
  constructor(
    private options: {
      clientId: string;
      roots: Record<string, string>;
      ownershipTag: string;
      rpc: TransmissionRpc;
      seedOnlyIntentDirectory?: string;
    },
  ) {}
  private directory(location: DownloadLocation) {
    const root = Object.hasOwn(this.options.roots, location.rootId)
      ? this.options.roots[location.rootId]
      : undefined;
    if (
      !root ||
      !path.isAbsolute(root) ||
      path.isAbsolute(location.relativePath) ||
      /[\x00-\x1f\\]/.test(location.relativePath) ||
      location.relativePath
        .split("/")
        .some((p) => !p || p === "." || p === "..")
    )
      throw new Error("Invalid managed download location");
    return path.join(root, location.relativePath);
  }
  private location(directory: string): DownloadLocation {
    for (const [rootId, root] of Object.entries(this.options.roots))
      if (directory.startsWith(path.resolve(root) + path.sep)) {
        const location = {
          rootId,
          relativePath: path.relative(root, directory),
        };
        this.directory(location);
        return location;
      }
    throw new Error("Torrent directory is outside managed roots");
  }
  private validateRef(ref: TorrentRef) {
    if (ref.clientId !== this.id)
      throw new Error("Torrent belongs to another client instance");
    if (!/^[a-f0-9]{40}$/.test(ref.nativeId))
      throw new Error("Invalid torrent identity");
  }
  private async get(ref: TorrentRef) {
    return (await this.getGroup([ref]))[0];
  }
  private async getGroup(refs: readonly TorrentRef[]) {
    const ids = new Set<string>();
    for (const ref of refs) {
      this.validateRef(ref);
      if (ids.has(ref.nativeId)) throw new Error("Duplicate torrent identity");
      ids.add(ref.nativeId);
    }
    if (!ids.size) throw new Error("Empty torrent group");
    const result = await this.options.rpc.call("torrent-get", {
      ids: [...ids],
      fields: [
        "hashString", "id", "addedDate",
        "downloadDir",
        "labels",
        "status",
        "leftUntilDone",
        "sizeWhenDone",
        "rateDownload",
        "error",
        "errorString",
        "files",
        "fileStats", "totalSize", "haveValid", "haveUnchecked", "downloadedEver", "doneDate",
      ],
    });
    const torrents = z.array(torrentSchema).parse(result.torrents);
    const rows = new Map<string,z.infer<typeof torrentSchema>>();
    for (const row of torrents) {
      const id = row.hashString.toLowerCase();
      if (!ids.has(id) || rows.has(id)) throw new Error("Unexpected torrent in response");
      if (!row.labels.includes(this.options.ownershipTag))
        throw new Error("Refusing to control an unmanaged torrent");
      this.location(row.downloadDir);
      rows.set(id,row);
    }
    return refs.map(ref => rows.get(ref.nativeId));
  }
  private async owned(ref: TorrentRef) {
    const row = await this.get(ref);
    if (!row) throw new TorrentNotFoundError();
    return row;
  }
  async ensureAdded(input: {
    metainfo: Uint8Array;
    location: DownloadLocation;
    seedOnly?: boolean;
  }): Promise<TorrentRef> {
    const metadata = inspectMetainfo(input.metainfo);
    const directory = this.directory(input.location);
    const ref = { clientId: this.id, nativeId: metadata.infoHash };
    const existing = await this.get(ref);
    if (input.seedOnly && existing && (path.normalize(existing.downloadDir) !== directory ||
      !this.isSeedOnly(existing) || !matchesManifest(existing,metadata.files)))
      throw new Error("Refusing to adopt an existing torrent as a seed-only layout");
    if (input.seedOnly) {
      if (!this.options.seedOnlyIntentDirectory)
        throw new Error("Seed-only seeding requires durable startup protection");
      await persistSeedOnlyIntent(this.options.seedOnlyIntentDirectory, {
        infoHash: metadata.infoHash, destination: directory,
        fileCount: metadata.files.length, ownershipTag: this.options.ownershipTag,
      });
    }
    if (!existing) {
      let failed: unknown;
      try {
        await this.options.rpc.call("torrent-add", {
          metainfo: Buffer.from(input.metainfo).toString("base64"),
          "download-dir": directory,
          paused: true,
          labels: [this.options.ownershipTag, ...(input.seedOnly ? [SEED_ONLY_LABEL] : [])],
          ...(input.seedOnly ? { "files-unwanted": metadata.files.map((_, index) => index) } : {}),
        });
      } catch (error) {
        failed = error;
      }
      // Resolve uncertain add acknowledgments by stable infohash, never by numeric ID.
      if (!(await this.get(ref)))
        throw failed ?? new Error("Torrent addition was not observed");
    }
    const row = await this.owned(ref);
    if (input.seedOnly && !this.isSeedOnly(row))
      throw new Error("Torrent engine did not retain seed-only file selection");
    if (path.normalize(row.downloadDir) !== directory)
      throw new Error("Existing torrent uses another layout");
    if (!matchesManifest(row,metadata.files))
      throw new Error("Torrent engine file layout differs from metainfo");
    return ref;
  }
  async inspect(ref: TorrentRef, expectedFiles?: TorrentManifest): Promise<TorrentSnapshot> {
    const row = await this.owned(ref);
    if (expectedFiles && !matchesManifest(row,expectedFiles))
      throw new Error("Torrent engine file layout differs from metainfo");
    return this.snapshot(ref,row);
  }
  async inspectGroup(refs: readonly TorrentRef[]) {
    const rows = await this.getGroup(refs);
    return rows.map((row,i) => row ? this.snapshot(refs[i]!,row) : null);
  }
  private snapshot(ref:TorrentRef, row:z.infer<typeof torrentSchema>):TorrentSnapshot {
    const seedOnly = row.labels.includes(SEED_ONLY_LABEL) || Boolean(this.seedIntent(ref));
    const physicalBytesKnown = row.totalSize !== undefined && row.haveValid !== undefined && row.haveUnchecked !== undefined;
    // Transmission's tr_stat_errtype: 1/2 are tracker responses, 3 is a local error.
    const errorKind = row.error === 0 ? null : row.error === 1 || row.error === 2 ? "tracker" : row.error === 3 ? "storage" : "unknown";
    return {
      ref,
      // The hash identifies content, not the registration that owns it.
      ...(row.id !== undefined && row.addedDate !== undefined && {
        registrationDigest:createHash("sha256").update(JSON.stringify([ref.clientId,ref.nativeId,row.id,row.addedDate])).digest("hex"),
      }),
      location: this.location(row.downloadDir),
      state: transmissionState(row.status),
      complete: physicalBytesKnown ? row.haveValid === row.totalSize && row.haveUnchecked === 0 : !seedOnly && row.leftUntilDone === 0,
      bytesDone: seedOnly && !physicalBytesKnown ? 0 : row.haveValid !== undefined ? row.haveValid + (row.haveUnchecked ?? 0) : row.sizeWhenDone - row.leftUntilDone,
      ...(physicalBytesKnown ? { verifiedBytes: row.haveValid, uncheckedBytes: row.haveUnchecked } : {}),
      ...(row.downloadedEver === undefined ? {} : { downloadedEver: row.downloadedEver }),
      sizeBytes: row.totalSize ?? row.sizeWhenDone,
      ...(seedOnly ? { seedOnly: this.isSeedOnly(row) } : {}),
      downloadBytesPerSecond: row.rateDownload,
      errorKind,
      integrityError: row.error === 3 && /^Please Verify Local Data! Piece #[0-9]+ is corrupt\.$/.test(row.errorString)
        ? "piece-mismatch" : null,
      message: errorKind === "tracker" ? "Torrent tracker reported a warning or error"
        : errorKind === "storage" ? "Torrent engine reported a local storage error"
        : errorKind === "unknown" ? "Torrent engine reported an unknown error" : null,
      observedAt: new Date().toISOString(),
      ...(row.doneDate && row.doneDate > 0 && row.doneDate <= Date.now() / 1000
        ? { completedAt: new Date(row.doneDate * 1000).toISOString() } : {}),
    };
  }
  async files(ref: TorrentRef) {
    const row = await this.owned(ref);
    return row.files.map((file, index) => {
      if (
        path.isAbsolute(file.name) ||
        /[\x00-\x1f\\]/.test(file.name) ||
        file.name.split("/").some((p) => !p || p === "." || p === "..")
      )
        throw new Error("Torrent file escaped its managed layout");
      return { index, path: path.join(row.downloadDir, file.name) };
    });
  }
  async quiesce(ref: TorrentRef, guard?:TorrentGuard) {
    const row = await this.owned(ref);
    guard?.(this.snapshot(ref,row));
    if (row.status === 0) return;
    await this.options.rpc.call("torrent-stop", { ids: [ref.nativeId] },!!guard);
    const deadline = Date.now() + 5000;
    let inactiveSince: number | null = null;
    for (;;) {
      // Transmission defers stop_soon() to its pulse. An old check can finish
      // first, exposing STOPPED before that stop cancels the next verification.
      // Only a stable inactive observation settles an issued stop request.
      if ((await this.inspect(ref)).state === "inactive") {
        inactiveSince ??= Date.now();
        if (Date.now() - inactiveSince >= 1000) return;
      } else inactiveSince = null;
      if (Date.now() > deadline)
        throw new Error("Torrent did not become quiescent");
      await Bun.sleep(50);
    }
  }
  async recheck(ref: TorrentRef, guard?:TorrentGuard) {
    await this.quiesce(ref,guard);
    if (guard) guard(await this.inspect(ref));
    await this.options.rpc.call("torrent-verify", { ids: [ref.nativeId] },!!guard);
  }
  async resume(ref: TorrentRef) {
    const row = await this.owned(ref);
    if (row.labels.includes(SEED_ONLY_LABEL) || this.seedIntent(ref)) return this.resumeSeedOnly(ref);
    if ((await this.inspect(ref)).state === "checking")
      throw new Error("Cannot resume a torrent during recheck");
    await this.options.rpc.call("torrent-start", { ids: [ref.nativeId] });
  }
  async resumeWhenStable(ref: TorrentRef) {
    const row = await this.owned(ref);
    if (row.labels.includes(SEED_ONLY_LABEL) || this.seedIntent(ref))
      throw new Error("Deferred start requires an ordinary download");
    // Transmission records start intent while checking and starts after verification.
    await this.options.rpc.call("torrent-start", { ids: [ref.nativeId] });
  }
  private isSeedOnly(row: z.infer<typeof torrentSchema>): boolean {
    return row.labels.includes(SEED_ONLY_LABEL) && row.fileStats?.length === row.files.length &&
      row.fileStats.every(file => !file.wanted);
  }
  private seedIntent(ref: TorrentRef) {
    this.validateRef(ref);
    return this.options.seedOnlyIntentDirectory ? readSeedOnlyIntent(this.options.seedOnlyIntentDirectory, ref.nativeId) : null;
  }
  async resumeSeedOnly(ref: TorrentRef, guard?:TorrentGuard) {
    const row = await this.owned(ref);
    const intent = this.seedIntent(ref);
    if (!intent || intent.destination !== path.normalize(row.downloadDir) ||
      intent.fileCount !== row.files.length || intent.ownershipTag !== this.options.ownershipTag)
      throw new Error("Seed-only startup protection is missing or differs from this torrent");
    if (!row.labels.includes(SEED_ONLY_LABEL)) throw new Error("Refusing to change an ordinary download to seed-only");
    guard?.(this.snapshot(ref,row));
    await this.options.rpc.call("torrent-set", { ids: [ref.nativeId], "files-unwanted": row.files.map((_, index) => index) },!!guard);
    const protectedRow = await this.owned(ref);
    if (!this.isSeedOnly(protectedRow) || [1, 2].includes(protectedRow.status))
      throw new Error("Seed-only file selection is missing or verification is still running");
    guard?.(this.snapshot(ref,protectedRow));
    await this.options.rpc.call("torrent-start", { ids: [ref.nativeId] },!!guard);
  }
  async removeRecord(ref: TorrentRef, guard?:TorrentGuard) {
    await this.quiesce(ref,guard);
    const row = await this.owned(ref);
    guard?.(this.snapshot(ref,row));
    if (row.status !== 0) throw Error("Refusing to remove a running torrent");
    await this.options.rpc.call("torrent-remove", {
      ids: [ref.nativeId],
      "delete-local-data": false,
    },!!guard);
    if (this.seedIntent(ref)) await this.forgetSeedOnlyIntent(ref, this.location(row.downloadDir));
  }
  async forgetSeedOnlyIntent(ref: TorrentRef, location: DownloadLocation) {
    this.validateRef(ref);
    if (await this.get(ref)) throw new Error("Cannot retire seed-only protection for an existing torrent");
    const intent = this.seedIntent(ref);
    if (!intent) return;
    if (!this.options.seedOnlyIntentDirectory || intent.destination !== this.directory(location) ||
      intent.ownershipTag !== this.options.ownershipTag) throw new Error("Seed-only removal intent differs from the owned layout");
    // All participating registration writers hold the same per-infohash mutex.
    // Only configuration metadata is retired; candidate and source bytes remain.
    unlinkSync(path.join(this.options.seedOnlyIntentDirectory, ref.nativeId + ".json"));
    const parent = openSync(this.options.seedOnlyIntentDirectory, "r");
    try { fsyncSync(parent); } finally { closeSync(parent); }
  }
  async protectDownload(ref: TorrentRef, guard:TorrentGuard) {
    await this.protectFiles(ref,false,guard);
  }
  async sealDownload(ref: TorrentRef, check?:TorrentGuard) {
    const guard = await this.protectFiles(ref,true,check);
    await this.resumeSeedOnly(ref,guard);
  }
  private async protectFiles(ref:TorrentRef, complete:boolean, check?:TorrentGuard) {
    if (!this.options.seedOnlyIntentDirectory) throw new Error("Canonical downloads require durable startup protection");
    const guard = check && ((row:TorrentSnapshot) => {
      if (!row.registrationDigest) throw Error("Missing registration identity");
      check(row);
    });
    await this.quiesce(ref,guard);
    const row = await this.owned(ref);
    guard?.(this.snapshot(ref,row));
    if (complete && (row.totalSize === undefined || row.haveValid !== row.totalSize || row.haveUnchecked !== 0))
      throw new Error("Cannot seal an incomplete or unchecked canonical download");
    // Persist before changing flags: an interrupted transition is repaired before daemon startup.
    await persistSeedOnlyIntent(this.options.seedOnlyIntentDirectory, { infoHash: ref.nativeId,
      destination: path.normalize(row.downloadDir), fileCount: row.files.length, ownershipTag: this.options.ownershipTag });
    if (guard) guard(await this.inspect(ref));
    await this.options.rpc.call("torrent-set", { ids: [ref.nativeId],
      labels: [...new Set([...row.labels, SEED_ONLY_LABEL])], "files-unwanted": row.files.map((_, index) => index) },!!guard);
    if (!complete) {
      const stopped = await this.inspect(ref);
      guard?.(stopped);
      if (stopped.state !== "inactive" || !stopped.seedOnly)
        throw Error("Missing durable protection for transfer recovery");
    }
    return guard;
  }
}
