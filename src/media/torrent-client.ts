import type { TransferObservation } from "@podible/engine/observation";

export type TorrentRef = { clientId: string; nativeId: string };
export type DownloadLocation = { rootId: string; relativePath: string };
export class TorrentNotFoundError extends Error {
  constructor() { super("Managed torrent record is missing"); this.name = "TorrentNotFoundError"; }
}
export type TorrentSnapshot = TransferObservation & {
  ref: TorrentRef;
  location: DownloadLocation;
  /** Clients with instance IDs can fence a replacement across a lost removal reply. */
  registrationDigest?: string;
  verifiedBytes?: number;
  uncheckedBytes?: number;
  downloadedEver?: number;
  sizeBytes: number | null;
  message: string | null;
  completedAt?: string;
  seedOnly?: boolean;
};

export type TorrentManifest = readonly { path: string; size: number }[];

export interface TorrentReader<Ref extends TorrentRef = TorrentRef, Row extends TorrentSnapshot = TorrentSnapshot> {
  readonly id:string;
  inspect(ref: Ref, expectedFiles?: TorrentManifest): Promise<Row>;
  /** One client read, in request order. Only confirmed absence is null. */
  inspectGroup?(refs: readonly Ref[]): Promise<readonly (Row | null)[]>;
}

export async function inspectIfPresent<Ref extends TorrentRef, Row extends TorrentSnapshot>(
  client:TorrentReader<Ref,Row>, ref:Ref, files?:TorrentManifest,
) {
  if (ref.clientId !== client.id) throw Error("Registration client changed");
  try {
    const row = await client.inspect(ref, files);
    if (!row) throw Error("Unconfirmed torrent observation");
    return row;
  } catch (error) {
    if (error instanceof TorrentNotFoundError) return null;
    throw error;
  }
}

// A guarded mutation must use the last client read before dispatch.
export type TorrentGuard = (current:TorrentSnapshot) => void;
export type SeedClient<Ref extends TorrentRef = TorrentRef> =
  Pick<TorrentClient,"id"|"capabilities"|"ensureAdded"|"forgetSeedOnlyIntent"> & {
    inspect(ref:Ref, expectedFiles?:TorrentManifest):Promise<TorrentSnapshot>;
    quiesce(ref:Ref, guard:TorrentGuard):Promise<void>;
    resumeSeedOnly?(ref:Ref, guard:TorrentGuard):Promise<void>;
    removeRecord(ref:Ref, guard:TorrentGuard):Promise<void>;
  };

export interface TorrentClient extends TorrentReader {
  readonly capabilities: {
    pausedAdd: boolean;
    recheck: boolean;
    derivedLayouts: boolean;
    metainfoVersions: readonly number[];
    readOnlySeeding?: boolean;
    canonicalDownloads?: boolean;
    optimisticSeeding?: boolean;
  };
  ensureAdded(input: {
    metainfo: Uint8Array;
    location: DownloadLocation;
    seedOnly?: boolean;
  }): Promise<TorrentRef>;
  files(ref: TorrentRef): Promise<{ index: number; path: string }[]>;
  quiesce(ref: TorrentRef, guard?: TorrentGuard): Promise<void>;
  recheck(ref: TorrentRef): Promise<void>;
  resume(ref: TorrentRef): Promise<void>;
  /** Queue an ordinary download to start once the client's current check finishes. */
  resumeWhenStable?(ref: TorrentRef): Promise<void>;
  removeRecord(ref: TorrentRef, guard?: TorrentGuard): Promise<void>;
  /** Retire only an exact seed-only intent after confirmed daemon absence. Caller serializes registration. */
  forgetSeedOnlyIntent?(ref: TorrentRef, location: DownloadLocation): Promise<void>;
  /** Persist no-download file selection before starting an exact-match symlink layout. */
  resumeSeedOnly?(ref: TorrentRef, guard?: TorrentGuard): Promise<void>;
  /** Permanently surrender write authority after a canonical initial download completes. */
  sealDownload?(ref: TorrentRef, guard?: TorrentGuard): Promise<void>;
}
