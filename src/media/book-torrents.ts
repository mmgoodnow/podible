import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { isBookBundle } from "@podible/books/files";
import { InventoryStore, provenConsumers } from "@podible/lifecycle/store";
import { promises as fs } from "node:fs";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookRegistrationSql } from "../db/lifecycle/transfer-links";
import { dbSql, typedGet } from "../db/typed";
import { bookReleaseRows } from "../db/lifecycle/book-attempts";
import { initializeManagedContent } from "./library-view";
import { observePinnedDownload, type DownloadStep } from "./transfer-manager";
import type { AppSettings, MediaType } from "../app-types";
import type { BooksRepo } from "../repo";
import { inspectMetainfo } from "./metainfo";
import { inspectDownloadMembers } from "./download-members";
import { managedBookTransmission } from "./managed-transmission";
import { bookContentRoot, prepareBookStorage } from "../library/book-storage";
import { sealObservedDownload, type SealedSource } from "./download-observation";
import { resolveDownloadFile, finalizeCanonicalDownloadFile, readCanonicalDownload } from "./canonical-download";
import { assertTorrentUseWritable } from "./torrent-use";
import { TorrentRecordsRepo } from "./torrent-records";
import { bindTransfer } from "../db/lifecycle/bindings";
import { downloadComplete, matchesTorrent } from "./download-lifecycle";
import type {
  DownloadLocation,
  TorrentClient,
  TorrentRef,
  TorrentSnapshot,
} from "./torrent-client";

export type BookTorrentBinding = {
  registrationId: number;
  transferId: string;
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
const bindingSelect = () => `SELECT t.registration_id AS registrationId,t.id AS transferId,t.native_id AS info_hash,b.book_id,b.release_ids,b.consumers_complete,
  t.backend,t.client_id,t.root_path,t.root_token,json_extract(t.location_json,'$.rootId') AS root_id,
  json_extract(t.location_json,'$.relativePath') AS relative_path,b.created_at
  FROM ${bookRegistrationSql()} b JOIN lifecycle_transfers t ON t.registration_id=b.torrent_id`;

/** Durable ownership, not execution state. Tombstones survive deletion of a book/release. */
export class BookTorrentsRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void = () => {},
  ) {}

  get(infoHash: string): BookTorrentBinding | null {
    const rows = this.db.query<Omit<BookTorrentBinding, "releaseIds"> & {release_ids: string; consumers_complete: number}, [string]>(
      `${bindingSelect()} WHERE t.native_id=? LIMIT 2`).all(infoHash.toLowerCase());
    if (rows.length > 1) throw new Error("Book torrent hash has ambiguous client bindings");
    const row = rows[0];
    if (!row) return null;
    if (row.backend !== "transmission" || row.root_id !== "books" || !row.root_path || !row.root_token || row.relative_path !== row.info_hash)
      throw new Error("Unknown book torrent backend or root");
    const { release_ids, consumers_complete, ...binding } = row;
    if (!consumers_complete) throw new Error("Book torrent has an unknown consumer");
    return { ...binding, releaseIds: releaseIds.parse(JSON.parse(release_ids)) };
  }

  reserve(input: {
    infoHash: string;
    bookId: number;
    clientId: string;
    rootPath: string;
    rootToken: string;
    offerKey?: string;
    layout?: "canonical" | ReturnType<typeof inspectMetainfo>["files"];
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
      { rootId: "books", relativePath: hash }, input.offerKey ?? "", { backend: "transmission", root_path: input.rootPath,
        root_token: input.rootToken, ownership_tag: "Podible Books" });
    const inventory = new InventoryStore(this.db);
    inventory.claimCustody(record.transfer_id, "book:" + input.bookId);
    if (!existing && input.layout) inventory.pinLayout(record.transfer_id, input.layout);
    return this.get(hash)!;
    }).immediate();
  }

  layout(binding: BookTorrentBinding) {
    return InventoryStore.layout(this.db, binding.client_id, binding.info_hash);
  }

  members(binding: BookTorrentBinding) {
    const files = this.layout(binding);
    if (files === "canonical") throw Error("Missing canonical download manifest");
    if (files) return files;
    const hash = binding.info_hash;
    const cached = this.db.query<{torrent_bytes:Uint8Array},[string]>(
      "SELECT torrent_bytes FROM torrent_cache WHERE info_hash=? AND torrent_bytes IS NOT NULL LIMIT 1").get(hash);
    if (!cached) throw new Error("Missing approved file list for managed book torrent");
    return inspectMetainfo(cached.torrent_bytes,hash).files;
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

    bindTransfer(this.db, "book", releaseId, binding.registrationId);
    }).immediate();
  }

  reclaimOrphan(
    expected: BookTorrentBinding,
    bookId: number,
  ): BookTorrentBinding {
    return this.db.transaction(() => {
      this.beforeWrite();
      const binding = this.get(expected.info_hash);

      if (binding) assertTorrentUseWritable(this.db, { clientId: binding.client_id, infoHash: binding.info_hash });
      if (
        !binding ||
        binding.registrationId !== expected.registrationId ||
        binding.transferId !== expected.transferId ||
        binding.client_id !== expected.client_id ||
        binding.root_path !== expected.root_path ||
        binding.root_token !== expected.root_token ||
        binding.book_id !== expected.book_id ||
        binding.releaseIds.length !== 0 ||
        (!provenConsumers(this.db,binding.client_id,binding.info_hash))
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
      new InventoryStore(this.db).claimCustody(binding.transferId, "book:" + bookId, "book:" + binding.book_id);
      return this.get(binding.info_hash)!;
    }).immediate();
  }

}

export interface BookDownloadClient {
  inspect(infoHash: string): Promise<TorrentSnapshot>;
  getImportSource(infoHash: string, assertActive?: () => void, sealed?:SealedSource): Promise<{basePath:string;selectedPaths:string[]}>;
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

// The caller holds the registration lock until the observation commits.
export function bookAddObservation(repo: BookRepo, client: TorrentClient | undefined, bookId: number,
  intent: { infoHash:string; clientId:string; rootToken:string; rootPath:string; admissionFormat?:MediaType },
  active: () => void, files: () => import("./torrent-client").TorrentManifest) {
  const current = () => {
    active();
    const row = repo.bookTorrents.get(intent.infoHash);
    if (!row || row.book_id !== bookId || row.client_id !== intent.clientId ||
        row.root_token !== intent.rootToken || row.root_path !== intent.rootPath)
      throw new Error("Interrupted book registration changed ownership");
    return row;
  };
  return {
    validate:current,
    async observe() {
      const binding = current();
      await validateDirectory(binding);
      const seen = await observePinnedDownload(clientFor(binding,client),refFor(binding),locationFor(binding),active,files());
      return seen === "absent" ? null : refFor(binding);
    },
  };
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

export async function prepareBookDownload<T>(
  repo: BookRepo & Pick<BooksRepo, "transaction" | "registrations" | "reuseTorrent">,
  settings: AppSettings,
  bookId: number,
  metainfo: Uint8Array,
  options: AddOptions,
  commit: (binding: BookTorrentBinding) => T,
  media: MediaType,
): Promise<DownloadStep<T>> {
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
  if (!binding && repo.bookReleases.forHash(metadata.infoHash).length)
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
      offerKey: options.offerKey,
      layout: client.capabilities.canonicalDownloads ? "canonical" : metadata.files,
    });
  }
  const reserved = binding;
  const client = clientFor(reserved, options.bookTorrentClient);
  const canonical = repo.bookTorrents.layout(reserved) === "canonical";
  const libraryRoot = path.resolve(reserved.root_path, "../..");
  const contentRoot = bookContentRoot(libraryRoot);
  const location = locationFor(reserved);
  const current = () => {
    const row = repo.bookTorrents.get(metadata.infoHash);
    if (!row || row.client_id !== reserved.client_id || row.root_token !== reserved.root_token ||
        row.root_path !== reserved.root_path) throw new Error("Book torrent ownership changed");
    return row;
  };
  let owner = reserved;
  const shared = () => owner.releaseIds.some(id => id !== options.retainedReleaseId);
  const validateConsumers = () => {
    const siblings = repo.bookReleases.forHash(metadata.infoHash);
    if (siblings.some(row => row.book_id !== bookId)) throw new Error("Book torrent belongs to another book");
    if (siblings.some(row => row.media_type !== media)) {
      if (!isBookBundle(metadata.files.map(file => path.extname(file.path).toLowerCase())))
        throw new Error("Infohash belongs to another book format");
      if (siblings.length !== owner.releaseIds.length || siblings.some(row => !owner.releaseIds.includes(row.id)))
        throw new Error("Cannot share a book transfer without an exact binding");
    }
    if (owner.book_id !== bookId && (owner.releaseIds.length || repo.catalog.getBookRow(owner.book_id)))
      throw new Error(`Torrent intent already belongs to book ${owner.book_id}`);
    if (options.retainedReleaseId !== undefined && !owner.releaseIds.includes(options.retainedReleaseId))
      throw new Error("Retained book registration changed ownership");
  };
  const unchanged = () => {
    const fresh = current();
    if (fresh.book_id !== owner.book_id || fresh.releaseIds.length !== owner.releaseIds.length ||
        owner.releaseIds.some(id => !fresh.releaseIds.includes(id)))
      throw new Error("Shared book registration changed during inspection");
    validateConsumers();
    return fresh;
  };
  let bound: {result:T} | undefined;
  const download: import("./transfer-manager").Download = {
    client, metadata, metainfo, assertActive, acquisitionId: bookId, offerKey: options.offerKey ?? "",
    currentMetainfo: options.currentMetainfo ?? (() => metainfo),
    blocked: () => repo.releaseHealth.isOfferBlocked({key:options.offerKey ?? "",infoHash:metadata.infoHash}),
    intent: { location, canonicalDownload: canonical },
    layout: { rootId: location.rootId, downloadRoot: reserved.root_path, contentRoot, owner: "Podible Books" },
    async checkStorage() {
      options.assertWanted?.();
      owner = current();
      validateConsumers();
      await validateDirectory(owner, !shared() && owner.book_id === bookId);
      if (canonical && !shared()) await prepareBookStorage(libraryRoot);
    },
    reservation: {
      admission: "book-add:" + media,
      assertWritable() {
        options.assertWanted?.();
        unchanged();
      },
      state() {
        if (shared()) return "join";
        if (owner.book_id !== bookId) return "reclaim";
        if (!priorReservation) return "fresh";
        return owner.releaseIds.length ? "retry" : "unbound";
      },
      validateTree: () => validateDownloadTree(directoryFor(owner), metadata, contentRoot),
    },
    beforeAdd() {
      options.assertWanted?.();
      owner = unchanged();
      if (owner.book_id !== bookId) owner = repo.bookTorrents.reclaimOrphan(owner, bookId);
      options.beforeAdd?.(owner);
    },
    records: {
      torrent: (clientId,nativeId) => repo.reuseTorrent({clientId,nativeId}),
      bindDownload(id,ref) {
        const row = repo.reuseTorrent(ref);
        if (!row || row.ownership_tag !== "Podible Books" || unchanged().book_id !== id)
          throw new Error("Missing book transfer");
        return row.id;
      },
    },
    recordPick() { bound = {result:commit(owner)}; },
  };
  return {
    download,
    registered() {
      if (!bound) throw new Error("Missing book registration binding");
      return bound.result;
    },
    reject(reason,_proof,detail) {
      if (reason === "capacity") throw new Error(detail);
      assertActive();
      throw new Error("Book registration rejected");
    },
  };
}

function downloadBinding(repo:BookRepo, hash:string, releaseId?:number) {
  const binding = repo.bookTorrents.get(hash);
  if (!binding || !binding.releaseIds.length || (releaseId !== undefined && !binding.releaseIds.includes(releaseId)) ||
      binding.releaseIds.some(id => {
        const release = repo.bookReleases.get(id);
        return release?.book_id !== binding.book_id || release.info_hash.toLowerCase() !== binding.info_hash;
      }))
    throw new Error("Book torrent release binding is missing or changed");
  return binding;
}

export function bookTransfer(repo:BookRepo, release:{info_hash:string;id:number}) {
  const binding = downloadBinding(repo,release.info_hash,release.id);
  return {binding,ref:refFor(binding),location:locationFor(binding)};
}

async function bookStorage(binding:BookTorrentBinding,client:TorrentClient) {
  return {client,contentRoot:bookContentRoot(path.resolve(binding.root_path,"../..")),
    sourceRoot:await validateDirectory(binding)};
}

export function bookMember(repo:BookRepo, binding:BookTorrentBinding, active:()=>void,
  record:(row:TorrentSnapshot)=>void, override?:TorrentClient) {
  const client = clientFor(binding,override);
  return {
    client, ref:refFor(binding), location:locationFor(binding),
    storage:() => bookStorage(binding,client),
    assertActive() {
      active();
      repo.releaseHealth.assertEligible("",binding.info_hash);
      const current = repo.bookTorrents.get(binding.info_hash);
      if (!current || current.registrationId !== binding.registrationId || current.root_token !== binding.root_token ||
          current.root_path !== binding.root_path || current.client_id !== binding.client_id ||
          current.relative_path !== binding.relative_path) throw Error("Book transfer moved before resume");
    },
    record,
  };
}

export function bookDownloadClient(
  repo: BookRepo,
  override?: TorrentClient,
  releaseId?: number,
): BookDownloadClient {
  const bindingFor = (hash:string) => downloadBinding(repo,hash,releaseId);
  return {
    async inspect(hash) {
      const binding = bindingFor(hash);
      const snapshot = await clientFor(binding, override).inspect(
        refFor(binding),
      );
      validateSnapshot(binding, snapshot);
      return snapshot;
    },
    async getImportSource(hash, assertActive, sealed) {
      repo.releaseHealth.assertEligible("", hash);
      const binding = bindingFor(hash);
      const client = clientFor(binding, override);
      const snapshot = await client.inspect(refFor(binding));
      validateSnapshot(binding, snapshot);
      if (!downloadComplete(snapshot))
        throw new Error("Managed book download is not complete");
      const {sourceRoot:directory,contentRoot} = await bookStorage(binding,client);
      assertActive?.();
      // A receipt can cross a sibling's import, but not a registration or layout change.
      if (sealed) {
        validateSnapshot(binding,sealed.row);
        if (sealed.sourceRoot !== directory || sealed.contentRoot !== contentRoot || !downloadComplete(sealed.row) ||
            sealed.row.registrationDigest !== snapshot.registrationDigest || sealed.row.sizeBytes !== snapshot.sizeBytes ||
            ((sealed.row.seedOnly || sealed.reservation && snapshot.registrationDigest) && !snapshot.seedOnly))
          throw Error("Book registration changed after sealing");
      }
      const canonical = sealed ? await readCanonicalDownload(contentRoot,directory)
        : await sealObservedDownload(contentRoot,directory,client,snapshot,assertActive);
      if (sealed && (!isDeepStrictEqual(canonical,sealed.reservation) || (canonical && !canonical.sealed)))
        throw Error("Book reservation changed after sealing");
      const files = await client.files(refFor(binding));
      if (!files.length) throw new Error("Managed book torrent has no files");
      await inspectDownloadMembers({ downloads: binding.root_path, contentRoot, sourceRoot:directory, files,
        manifest: canonical?.files ?? repo.bookTorrents.members(binding) });
      const selectedPaths: string[] = [];
      for (const file of files) {
        const expected = canonical?.files[file.index];
        if (expected?.relativePath) await finalizeCanonicalDownloadFile(contentRoot, directory, file.path, expected.size);
        selectedPaths.push(file.path);
      }
      assertActive?.();
      repo.releaseHealth.assertEligible("", hash);
      return { basePath: directory, selectedPaths };
    },
  };
}
