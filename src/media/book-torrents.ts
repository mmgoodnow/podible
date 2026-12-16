import path from "node:path";
import { isBookBundle } from "@podible/books/files";
import { provenConsumers } from "@podible/lifecycle/store";
import { promises as fs } from "node:fs";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookRegistrationSql, canPauseWithdrawnBook } from "../db/lifecycle/transfer-links";
import { torrentSql } from "../db/lifecycle/transfers";
import { usesLifecycle } from "../db/lifecycle/installation";
import { dbSql, typedGet } from "../db/typed";
import { bookReleaseRows } from "../db/lifecycle/book-attempts";
import { initializeManagedContent } from "./library-view";
import { pauseIfUnneeded, resumeDownload } from "./transfer-controls";
import { observePinnedDownload, registerTransfer } from "./transfer-manager";
import type { AppSettings, MediaType } from "../app-types";
import type { BooksRepo } from "../repo";
import {
  RtorrentClient,
  type RtorrentDownloadState,
  type RtorrentImportSource,
} from "../rtorrent";
import { inspectMetainfo } from "./metainfo";
import { managedBookTransmission } from "./managed-transmission";
import { bookContentRoot, prepareBookStorage } from "../library/book-storage";
import { prepareCanonicalDownload, resolveDownloadFile, sealCanonicalDownload, finalizeCanonicalDownloadFile, readCanonicalDownload } from "./canonical-download";
import { assertTorrentUseWritable, withDatabaseTorrentUse, withRegistrationLock } from "./torrent-use";
import { TorrentRecordsRepo } from "./torrent-records";
import { bindTransfer, bookOwners } from "../db/lifecycle/bindings";
import { downloadComplete, matchesTorrent } from "./download-lifecycle";
import type {
  DownloadLocation,
  TorrentClient,
  TorrentRef,
  TorrentSnapshot,
} from "./torrent-client";

export type BookTorrentBinding = {
  info_hash: string;
  book_id: number;
  releaseIds: number[];
  backend: "transmission";
  client_id: string;
  root_path: string;
  root_token: string;
  root_id: "books";
  relative_path: string;
  created_at: string;
};

const releaseIds = z.array(z.number().int().positive().safe());
const bindingSelect = (shared: boolean) => `SELECT t.native_id AS info_hash,b.book_id,b.release_ids,b.consumers_complete,
  t.backend,t.client_id,t.root_path,t.root_token,json_extract(t.location_json,'$.rootId') AS root_id,
  json_extract(t.location_json,'$.relativePath') AS relative_path,b.created_at
  FROM ${bookRegistrationSql(shared)} b JOIN ${torrentSql(shared).records} t ON t.id=b.torrent_id`;

/** Durable ownership, not execution state. Tombstones survive deletion of a book/release. */
export class BookTorrentsRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void = () => {},
  ) {}

  get(infoHash: string): BookTorrentBinding | null {
    return this.binding(infoHash, "read");
  }

  private binding(infoHash: string, purpose: "read" | "pause"): BookTorrentBinding | null {
    const rows = this.db.query<Omit<BookTorrentBinding, "releaseIds"> & {release_ids: string; consumers_complete: number}, [string]>(
      `${bindingSelect(usesLifecycle(this.db))} WHERE t.native_id=? LIMIT 2`).all(infoHash.toLowerCase());
    if (rows.length > 1) throw new Error("Book torrent hash has ambiguous client bindings");
    const row = rows[0];
    if (!row) return null;
    if (row.backend !== "transmission" || row.root_id !== "books" || !row.root_path || !row.root_token || row.relative_path !== row.info_hash)
      throw new Error("Unknown book torrent backend or root");
    const { release_ids, consumers_complete, ...binding } = row;
    if (!consumers_complete) {
      if (purpose === "pause") return null;
      throw new Error("Book torrent has an unknown consumer");
    }
    return { ...binding, releaseIds: releaseIds.parse(JSON.parse(release_ids)) };
  }

  reserve(input: {
    infoHash: string;
    bookId: number;
    clientId: string;
    rootPath: string;
    rootToken: string;
    canonicalDownload?: boolean;
  }): BookTorrentBinding {
    return this.db.transaction(() => {
    this.beforeWrite();
    const hash = input.infoHash.toLowerCase();
    assertTorrentUseWritable(this.db, { clientId: input.clientId, infoHash: hash });
    if (
      !/^[a-f0-9]{40}$/.test(hash) ||
      !Number.isSafeInteger(input.bookId) ||
      input.bookId <= 0 ||
      !input.clientId ||
      !path.isAbsolute(input.rootPath) ||
      !/^[a-f0-9-]{36}$/.test(input.rootToken)
    )
      throw new Error("Invalid book torrent intent");
    const existing = this.get(hash);
    if (existing && existing.book_id !== input.bookId)
      throw new Error(
        `Torrent intent already belongs to book ${existing.book_id}`,
      );
    if (existing && existing.client_id !== input.clientId)
      throw new Error("Book torrent belongs to another client instance");
    const record = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve({ clientId: input.clientId, nativeId: hash },
      { rootId: "books", relativePath: hash }, "", { backend: "transmission", root_path: input.rootPath,
        root_token: input.rootToken, ownership_tag: "Podible Books" });
    this.db.query(`INSERT INTO ${bookOwners(this.db)}(torrent_id,book_id,created_at) VALUES(?,?,?) ON CONFLICT(torrent_id) DO NOTHING`)
      .run(record.id, input.bookId, new Date().toISOString());
    if (!existing && input.canonicalDownload) this.db.query(`INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)`)
      .run(`canonical-book-download:${input.clientId}:${hash}`, JSON.stringify({ rootToken: input.rootToken }), new Date().toISOString());
    return this.get(hash)!;
    }).immediate();
  }

  usesCanonicalDownload(binding: BookTorrentBinding): boolean {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(`canonical-book-download:${binding.client_id}:${binding.info_hash}`) as { value_json: string } | null;
    return row ? JSON.parse(row.value_json).rootToken === binding.root_token : false;
  }

  canShare() { return usesLifecycle(this.db); }

  async pauseWithdrawn(hash: string, releaseId: number, client: TorrentClient | undefined, assertActive: () => void) {
    const binding = this.binding(hash,"pause");
    if (!binding) return; // No control over legacy or unidentified consumers.
    const records = new TorrentRecordsRepo(this.db, this.beforeWrite);
    const row = records.get(binding.client_id, hash);
    if (!row || !binding.releaseIds.includes(releaseId)) throw new Error("Missing download owner");
    await validateDirectory(binding);
    await pauseIfUnneeded(clientFor(binding,client), {
      ref: refFor(binding), location: locationFor(binding), owner: "Podible Books", downloadId: row.id, assertActive,
      records: {
        torrent: (id,hash) => records.get(id,hash),
        canPauseWithdrawnDownload: id => {
          const fresh = this.binding(hash,"pause");
          return !!fresh && fresh.client_id === binding.client_id && fresh.root_token === binding.root_token &&
            fresh.root_path === binding.root_path && fresh.releaseIds.includes(releaseId) &&
            canPauseWithdrawnBook(this.db,id,binding.book_id);
        },
      },
    });
  }

  attach(infoHash: string, releaseId: number) {
    return this.db.transaction(() => {
    this.beforeWrite();
    const binding = this.get(infoHash);
    if (!binding) throw new Error("Book torrent intent is missing");
    assertTorrentUseWritable(this.db, { clientId: binding.client_id, infoHash: binding.info_hash });
    const release = typedGet(
      this.db,
      dbSql
        .selectFrom(bookReleaseRows(this.db))
        .select(["book_id", "info_hash"])
        .where("id", "=", releaseId),
    );
    if (
      !release ||
      release.book_id !== binding.book_id ||
      release.info_hash.toLowerCase() !== binding.info_hash
    )
      throw new Error("Release does not match its book torrent intent");
    if (binding.releaseIds.length && !binding.releaseIds.includes(releaseId) && !usesLifecycle(this.db))
      throw new Error("Book torrent is already attached to another release");
    const torrent = new TorrentRecordsRepo(this.db).get(binding.client_id, binding.info_hash);
    if (!torrent) throw new Error("Missing book transfer");
    bindTransfer(this.db, "book", releaseId, torrent.id);
    }).immediate();
  }

  reclaimOrphan(
    expected: BookTorrentBinding,
    bookId: number,
  ): BookTorrentBinding {
    return this.db.transaction(() => {
      this.beforeWrite();
      const binding = this.get(expected.info_hash);
      const shared = usesLifecycle(this.db);
      if (binding) assertTorrentUseWritable(this.db, { clientId: binding.client_id, infoHash: binding.info_hash });
      if (
        !binding ||
        binding.client_id !== expected.client_id ||
        binding.root_path !== expected.root_path ||
        binding.root_token !== expected.root_token ||
        binding.book_id !== expected.book_id ||
        binding.releaseIds.length !== 0 ||
        (shared && !provenConsumers(this.db,binding.client_id,binding.info_hash))
      )
        throw new Error(
          "Orphan book torrent ownership changed during reclamation",
        );
      if (
        typedGet(
          this.db,
          dbSql
            .selectFrom("books")
            .select("id")
            .where("id", "=", binding.book_id),
        )
      )
        throw new Error("Cannot reclaim a torrent from an existing book");
      if (
        !typedGet(
          this.db,
          dbSql.selectFrom("books").select("id").where("id", "=", bookId),
        )
      )
        throw new Error("Cannot reclaim a torrent for a missing book");
      this.db.query(`UPDATE ${bookOwners(this.db)} SET book_id=? WHERE torrent_id=(
        SELECT id FROM ${torrentSql(shared).records} WHERE client_id=? AND native_id=?)`)
        .run(bookId, binding.client_id, binding.info_hash);
      return this.get(binding.info_hash)!;
    }).immediate();
  }

  use<T>(binding: BookTorrentBinding, prepare: () => Promise<() => T>, identity?: string, pin?: () => void, after?:()=>void) {
    return withDatabaseTorrentUse(this.db, this.beforeWrite, { clientId: binding.client_id, infoHash: binding.info_hash },
      async settle => {
        const bind = await prepare();
        // A restart sees either the pending admission or the complete
        // binding and child job, never a committed job with a leaked token.
        return this.db.transaction(() => {
          const result = bind();
          settle();
          after?.();
          return result;
        }).immediate();
      }, identity, pin);
  }
}

export interface BookDownloadClient {
  inspect(infoHash: string): Promise<TorrentSnapshot>;
  resumeDownload(infoHash: string, assertActive: () => void): Promise<void>;
  getImportSource(infoHash: string, assertActive?: () => void): Promise<RtorrentImportSource>;
}

/** Legacy transport and old durable checkpoints end at this boundary. */
export function legacyBookSnapshot(state: RtorrentDownloadState, hash: string): TorrentSnapshot {
  return {
    ref: { clientId: "legacy-rtorrent", nativeId: hash },
    location: { rootId: "legacy", relativePath: hash },
    state: !state.isActive ? "inactive" : state.complete ? "seeding" : "downloading",
    complete: state.complete, bytesDone: state.bytesDone, sizeBytes: state.sizeBytes,
    downloadBytesPerSecond: state.downRate, message: state.message,
    observedAt: new Date().toISOString(),
  };
}

type BookRepo = Pick<BooksRepo, "bookReleases" | "releaseHealth"> & { catalog: Pick<BooksRepo["catalog"], "getBookRow"> } & {
  readonly bookTorrents: BookTorrentsRepo;
};
const locationFor = (binding: BookTorrentBinding): DownloadLocation => ({
  rootId: binding.root_id,
  relativePath: binding.relative_path,
});
const refFor = (binding: BookTorrentBinding): TorrentRef => ({
  clientId: binding.client_id,
  nativeId: binding.info_hash,
});
const rootInitializations = new Map<string, Promise<string>>();

function directoryFor(binding: BookTorrentBinding) {
  if (
    binding.backend !== "transmission" ||
    binding.root_id !== "books" ||
    binding.relative_path !== binding.info_hash ||
    !/^[a-f0-9]{40}$/.test(binding.info_hash) ||
    !path.isAbsolute(binding.root_path)
  )
    throw new Error("Invalid persisted book torrent location");
  return path.join(binding.root_path, binding.relative_path);
}

async function managedRoot(libraryRoot: string) {
  if (!path.isAbsolute(libraryRoot))
    throw new Error("Book library root must be absolute");
  await fs.mkdir(libraryRoot, { recursive: true });
  const canonical = await fs.realpath(libraryRoot);
  for (const directory of [
    path.join(canonical, ".podible"),
    path.join(canonical, ".podible", "downloads"),
  ]) {
    await fs.mkdir(directory, { recursive: true });
    const stat = await fs.lstat(directory);
    if (
      !stat.isDirectory() ||
      stat.isSymbolicLink() ||
      (await fs.realpath(directory)) !== directory
    )
      throw new Error("Unsafe managed book download root");
    if (stat.dev !== (await fs.stat(canonical)).dev)
      throw new Error("Book downloads must share the library filesystem");
  }
  const rootPath = path.join(canonical, ".podible", "downloads");
  let initialization = rootInitializations.get(rootPath);
  if (!initialization) {
    initialization = initializeManagedContent(rootPath);
    rootInitializations.set(rootPath, initialization);
  }
  try {
    return { rootPath, rootToken: await initialization };
  } finally {
    if (rootInitializations.get(rootPath) === initialization)
      rootInitializations.delete(rootPath);
  }
}

async function readOwnership(file: string): Promise<unknown | null> {
  let stat;
  try {
    stat = await fs.lstat(file);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
  if (!stat.isFile() || stat.isSymbolicLink())
    throw new Error("Invalid book torrent ownership marker");
  return JSON.parse(await fs.readFile(file, "utf8"));
}

async function validateDirectory(binding: BookTorrentBinding, create = false) {
  const directory = directoryFor(binding);
  const validate = async (entry: string) => {
    const stat = await fs.lstat(entry);
    if (
      !stat.isDirectory() ||
      stat.isSymbolicLink() ||
      (await fs.realpath(entry)) !== entry
    )
      throw new Error("Unsafe managed book download directory");
  };
  await validate(binding.root_path);
  const rootOwner = await readOwnership(
    path.join(binding.root_path, ".podible-content.json"),
  );
  if (
    !rootOwner ||
    typeof rootOwner !== "object" ||
    !("id" in rootOwner) ||
    rootOwner.id !== binding.root_token
  )
    throw new Error("Managed book download root identity changed");
  if (create) await fs.mkdir(directory, { recursive: true });
  await validate(directory);
  const marker = path.join(directory, ".podible-book-torrent.json");
  const expected = {
    rootToken: binding.root_token,
    clientId: binding.client_id,
    infoHash: binding.info_hash,
  };
  let owner = await readOwnership(marker);
  if (owner === null && create) {
    if ((await fs.readdir(directory)).length)
      throw new Error("Book torrent directory is nonempty and unowned");
    try {
      const file = await fs.open(marker, "wx", 0o600);
      try {
        await file.writeFile(JSON.stringify(expected));
        await file.sync();
      } finally {
        await file.close();
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    }
    owner = await readOwnership(marker);
  }
  if (JSON.stringify(owner) !== JSON.stringify(expected))
    throw new Error("Book torrent directory ownership changed");
  return directory;
}

async function validateDownloadTree(
  directory: string,
  metadata: ReturnType<typeof inspectMetainfo>,
  contentRoot: string,
) {
  const files = new Set(metadata.files.map((file) => file.path));
  const directories = new Set(
    metadata.files.flatMap((file) => {
      const parts = file.path.split("/");
      return parts
        .slice(0, -1)
        .map((_, index) => parts.slice(0, index + 1).join("/"));
    }),
  );
  const walk = async (relative: string) => {
    for (const entry of await fs.readdir(path.join(directory, relative), {
      withFileTypes: true,
    })) {
      if (!relative && entry.name === ".podible-book-torrent.json") continue;
      const name = relative ? relative + "/" + entry.name : entry.name;
      const absolute = path.join(directory, name);
      if (entry.isSymbolicLink()) {
        const file = metadata.files.find(file => file.path === name);
        const plan = await readCanonicalDownload(contentRoot, directory);
        if (!file || !plan) throw new Error("Unsafe managed book download file");
        await resolveDownloadFile(contentRoot, directory, absolute, plan.sealed ? file.size : undefined);
        continue;
      }
      if ((await fs.realpath(absolute)) !== absolute) throw new Error("Unsafe managed book download file");
      if (entry.isDirectory() && directories.has(name)) await walk(name);
      else if (!entry.isFile() || !files.has(name))
        throw new Error("Unexpected file in managed book download directory");
    }
  };
  await walk("");
}

function clientFor(binding: BookTorrentBinding, override?: TorrentClient) {
  const client = override ?? managedBookTransmission(binding.root_path);
  if (client.id !== binding.client_id)
    throw new Error("Book torrent belongs to another client instance");
  return client;
}

function validateSnapshot(
  binding: BookTorrentBinding,
  snapshot: TorrentSnapshot,
) {
  if (!matchesTorrent(snapshot, refFor(binding), locationFor(binding)))
    throw new Error("Book torrent identity or location changed");
}

async function sealedBundle(binding: BookTorrentBinding, directory: string) {
  const root = bookContentRoot(path.resolve(binding.root_path, "../.."));
  const plan = await readCanonicalDownload(root, directory);
  return plan?.ready && plan.sealed && plan.clientId === binding.client_id && plan.infoHash === binding.info_hash;
}

// The caller holds the registration lock until the observation commits.
export function reconcileBookAdd(repo: BookRepo, client: TorrentClient | undefined, bookId: number,
  intent: { infoHash:string; clientId:string; rootToken:string; rootPath:string; admissionFormat?:MediaType },
  active: () => void, settle: (observed: TorrentRef | null) => void, files: import("./torrent-client").TorrentManifest,
  after:()=>void) {
  const current = () => {
    active();
    const row = repo.bookTorrents.get(intent.infoHash);
    if (!row || row.book_id !== bookId || row.client_id !== intent.clientId ||
        row.root_token !== intent.rootToken || row.root_path !== intent.rootPath)
      throw new Error("Interrupted book registration changed ownership");
    return row;
  };
  const binding = current();
  return repo.bookTorrents.use(binding, async () => {
    await validateDirectory(binding);
    const seen = await observePinnedDownload(clientFor(binding,client),refFor(binding),locationFor(binding),active,files);
    return () => {
      current();
      settle(seen === "absent" ? null : refFor(binding));
    };
  }, intent.admissionFormat ? "book-add:" + intent.admissionFormat : "book-add", undefined, after);
}

type AddOptions = {
  assertWanted?: () => void;
  offerKey?: string;
  beforeAdd?: (binding: BookTorrentBinding) => void;
  retainedReleaseId?: number;
  bookTorrentClient?: TorrentClient;
  assertActive?: () => void;
  currentMetainfo?: () => Uint8Array;
};

export function ensureBookTorrentAdded(repo: BookRepo, settings: AppSettings, bookId: number,
  metainfo: Uint8Array, options: AddOptions = {}) {
  return registerBookDownload(repo, settings, bookId, metainfo, options, binding => binding);
}

export async function registerBookDownload<T>(
  repo: BookRepo,
  settings: AppSettings,
  bookId: number,
  metainfo: Uint8Array,
  options: AddOptions,
  commit: (binding: BookTorrentBinding) => T,
  media?: MediaType,
) {
  const metadata = inspectMetainfo(metainfo);
  if (
    metadata.files.some(
      (file) =>
        file.path.split("/")[0]?.normalize("NFC").toLowerCase() ===
        ".podible-book-torrent.json",
    )
  )
    throw new Error("Metainfo collides with the book torrent ownership marker");
  const assertActive = () => {
    options.assertActive?.();
    repo.releaseHealth.assertEligible(options.offerKey ?? "", metadata.infoHash);
  };
  assertActive();
  let binding = repo.bookTorrents.get(metadata.infoHash);
  let priorReservation = !!binding;
  if (!binding && media && repo.bookReleases.forHash(metadata.infoHash).length)
    throw new Error("Cannot share a book transfer without an exact binding");
  if (!binding) {
    const { rootPath, rootToken } = await managedRoot(settings.libraryRoot);
    const client =
      options.bookTorrentClient ?? managedBookTransmission(rootPath);
    assertActive();
    // Another caller may have reserved this hash while the root was opening.
    priorReservation = !!repo.bookTorrents.get(metadata.infoHash);
    binding = repo.bookTorrents.reserve({
      infoHash: metadata.infoHash,
      bookId,
      clientId: client.id,
      rootPath,
      rootToken,
      canonicalDownload: Boolean(client.capabilities.canonicalDownloads),
    });
  }
  const reserved = binding;
  const register = async () => {
    assertActive();
    options.assertWanted?.();
    const binding = repo.bookTorrents.get(metadata.infoHash);
    if (!binding || binding.client_id !== reserved.client_id || binding.root_token !== reserved.root_token ||
        binding.root_path !== reserved.root_path) throw new Error("Book torrent ownership changed");
    const siblings = media ? repo.bookReleases.forHash(metadata.infoHash) : [];
    if (siblings.some(row => row.book_id !== bookId)) throw new Error("Book torrent belongs to another book");
    if (siblings.some(row => row.media_type !== media)) {
      if (!repo.bookTorrents.canShare() || !isBookBundle(metadata.files.map(file => path.extname(file.path).toLowerCase())))
        throw new Error("Infohash belongs to another book format");
      if (siblings.length !== binding.releaseIds.length || siblings.some(row => !binding.releaseIds.includes(row.id)))
        throw new Error("Cannot share a book transfer without an exact binding");
    }
    const reclaim = binding.book_id !== bookId;
    if (
      reclaim &&
      (binding.releaseIds.length !== 0 || repo.catalog.getBookRow(binding.book_id))
    )
      throw new Error(
        `Torrent intent already belongs to book ${binding.book_id}`,
      );
    const client = clientFor(binding, options.bookTorrentClient);
    if (options.retainedReleaseId !== undefined && !binding.releaseIds.includes(options.retainedReleaseId))
      throw new Error("Retained book registration changed ownership");
    if (media && binding.releaseIds.some(id => id !== options.retainedReleaseId)) {
      // The sibling already owns this transfer. Joining is observation-only:
      // never re-add or resume a paused transfer to create another consumer.
      const directory = await validateDirectory(binding);
      const seen = await client.inspect(refFor(binding));
      validateSnapshot(binding,seen);
      if (seen.seedOnly && (!downloadComplete(seen) || !await sealedBundle(binding,directory)))
        throw new Error("Cannot join a seed-only registration without a sealed download");
      assertActive();
      const fresh = repo.bookTorrents.get(metadata.infoHash);
      if (!fresh || fresh.book_id !== bookId || fresh.client_id !== client.id ||
          fresh.root_token !== binding.root_token || fresh.root_path !== binding.root_path ||
          binding.releaseIds.some(id => !fresh.releaseIds.includes(id)))
        throw new Error("Shared book registration changed during inspection");
      return commit(fresh);
    }
    const directory = await validateDirectory(binding, !reclaim);
    const originalLibraryRoot = path.resolve(binding.root_path, "../..");
    const contentRoot = repo.bookTorrents.usesCanonicalDownload(binding)
      ? await prepareBookStorage(originalLibraryRoot) : bookContentRoot(originalLibraryRoot);
    await prepareCanonicalDownload({ contentRoot, sourceRoot: directory, clientId: client.id, metainfo,
      allowCreate: repo.bookTorrents.usesCanonicalDownload(binding), assertActive: options.assertActive });
    await validateDownloadTree(directory, metadata, contentRoot);
    assertActive();
    if (reclaim) {
      const snapshot = await client.inspect(refFor(binding));
      validateSnapshot(binding, snapshot);
      assertActive();
      options.assertWanted?.();
    }
    const owner = reclaim ? repo.bookTorrents.reclaimOrphan(binding, bookId) : binding;
    return repo.bookTorrents.use(owner, async () => {
      // A binding proves ownership, not that the torrent still exists.
      // Only an explicit not-found under this lock permits another add.
      const seen = media && priorReservation
        ? await observePinnedDownload(client,refFor(owner),locationFor(owner),assertActive,metadata.files) : "absent";
      const present = seen !== "absent";
      options.assertWanted?.();
      const ref = present ? refFor(owner) : await registerTransfer(client, {
        mode: "download", infoHash: owner.info_hash,
        metainfo: options.currentMetainfo?.() ?? metainfo,
        location: locationFor(owner),
      });
      const snapshot = present ? seen : await client.inspect(ref);
      validateSnapshot(owner, snapshot);
      if (snapshot.seedOnly) throw new Error("Cannot resume a seed-only registration as a book download");
      // A job-backed registration stays paused until the binding and the
      // observing job commit. Standalone maintenance has no child worker.
      if (!media) await resumeDownload(client, { ref, location: locationFor(owner), assertActive },
        snapshot, present ? "recover" : "start");
      return () => commit(owner);
    }, media ? "book-add:" + media : undefined, media ? () => {
      options.assertWanted?.();
      const fresh = repo.bookTorrents.get(metadata.infoHash);
      if (!fresh || fresh.book_id !== bookId || fresh.client_id !== client.id ||
          fresh.root_token !== owner.root_token || fresh.root_path !== owner.root_path)
        throw new Error("Book registration changed before admission");
      options.beforeAdd?.(fresh);
    } : undefined);
  };
  return media ? withRegistrationLock({clientId:reserved.client_id,infoHash:metadata.infoHash}, register) : register();
}

function downloadBinding(repo:BookRepo, hash:string, releaseId?:number) {
  const binding = repo.bookTorrents.get(hash);
  if (!binding) return null;
  if (!binding.releaseIds.length || (releaseId !== undefined && !binding.releaseIds.includes(releaseId)) ||
      binding.releaseIds.some(id => {
        const release = repo.bookReleases.get(id);
        return release?.book_id !== binding.book_id || release.info_hash.toLowerCase() !== binding.info_hash;
      }))
    throw new Error("Book torrent release binding is missing or changed");
  return binding;
}

export function bookTransfer(repo:BookRepo, release:{info_hash:string;id:number}) {
  const binding = downloadBinding(repo,release.info_hash,release.id);
  if (!binding) throw new Error("Missing ordered transfer");
  return {binding,ref:refFor(binding),location:locationFor(binding)};
}

export function bookGroupReader(binding:BookTorrentBinding, override?:TorrentClient) {
  const client = clientFor(binding,override);
  return client.inspectGroup?.bind(client);
}

/** Missing binding means a pre-Transmission release. Never infer its backend from settings. */
export function bookDownloadClient(
  repo: BookRepo,
  settings: AppSettings,
  override?: TorrentClient,
  releaseId?: number,
): BookDownloadClient {
  const legacy = new RtorrentClient(settings.rtorrent);
  const bindingFor = (hash:string) => downloadBinding(repo,hash,releaseId);
  return {
    async inspect(hash) {
      const binding = bindingFor(hash);
      if (!binding) return legacyBookSnapshot(await legacy.getDownloadState(hash), hash);
      const snapshot = await clientFor(binding, override).inspect(
        refFor(binding),
      );
      validateSnapshot(binding, snapshot);
      return snapshot;
    },
    async resumeDownload(hash, assertActive) {
      const binding = bindingFor(hash);
      // Historical rTorrent records remain read-only; never adopt/control them.
      if (!binding) return;
      const client = clientFor(binding, override);
      await withRegistrationLock({clientId:client.id, infoHash:hash}, async () => {
        const current = bindingFor(hash);
        if (!current || current.client_id !== client.id || current.root_token !== binding.root_token ||
            current.root_path !== binding.root_path) throw new Error("Book transfer moved before resume");
        await resumeDownload(client, { ref: refFor(current), location: locationFor(current), assertActive() {
          assertActive();
          repo.releaseHealth.assertEligible("", hash);
        } });
      });
    },
    async getImportSource(hash, assertActive) {
      repo.releaseHealth.assertEligible("", hash);
      const binding = bindingFor(hash);
      if (!binding) return legacy.getImportSource(hash);
      const client = clientFor(binding, override);
      const snapshot = await client.inspect(refFor(binding));
      validateSnapshot(binding, snapshot);
      if (!downloadComplete(snapshot))
        throw new Error("Managed book download is not complete");
      const directory = await validateDirectory(binding);
      const contentRoot = bookContentRoot(path.resolve(binding.root_path, "../.."));
      assertActive?.();
      if (!snapshot.seedOnly || !await sealedBundle(binding,directory))
        await sealCanonicalDownload(contentRoot, directory, client, refFor(binding), assertActive);
      const canonical = await readCanonicalDownload(contentRoot, directory);
      const files = await client.files(refFor(binding));
      if (!files.length) throw new Error("Managed book torrent has no files");
      if (canonical && (files.length !== canonical.files.length || new Set(files.map(file => file.index)).size !== files.length))
        throw new Error("Managed book torrent manifest changed");
      const selectedPaths: string[] = [];
      for (const file of files) {
        const relative = path.relative(directory, file.path);
        if (
          !relative ||
          relative === ".." ||
          relative.startsWith(`..${path.sep}`) ||
          path.isAbsolute(relative) ||
          /[\x00-\x1f\\]/.test(relative)
        )
          throw new Error("Book torrent file escaped its managed layout");
        const expected = canonical?.files[file.index];
        if (canonical && (!expected || expected.path !== relative)) throw new Error("Book torrent member differs from its manifest");
        await resolveDownloadFile(contentRoot, directory, file.path, expected?.size);
        if (expected?.relativePath) await finalizeCanonicalDownloadFile(contentRoot, directory, file.path, expected.size);
        selectedPaths.push(file.path);
      }
      repo.releaseHealth.assertEligible("", hash);
      return { basePath: directory, selectedPaths };
    },
  };
}
