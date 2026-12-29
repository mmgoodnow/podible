import type { BookReleases } from "../library/book-releases";
import type { ReleaseHealthRepo } from "./release-health";
import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { InventoryStore, provenConsumers } from "@podible/lifecycle/store";
import { promises as fs } from "node:fs";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookRow } from "./stewardship-attention-query";
import { torrentRecords } from "../db/lifecycle/transfers";
import { bookRegistrationSql } from "../db/lifecycle/transfer-links";
import { bookReleaseRows } from "../db/lifecycle/book-attempts";
import { initializeManagedContent } from "./library-view";
import { scopedDownloadControls } from "./transfer-controls";
import type { inspectMetainfo } from "./metainfo";
import { adoptReservedMembers, inspectDownloadMembers } from "./download-members";
import { managedBookTransmission } from "./managed-transmission";
import { bookContentRoot } from "../library/book-storage";
import { registeredMember, sealObservedDownload, verifyCompletion, type SealedSource } from "./download-observation";
import { resolveDownloadMembers, readCanonicalDownload } from "./canonical-download";
import { assertTorrentUseWritable } from "../db/torrent-records";
import { TorrentRecordsRepo } from "../db/torrent-records";
import { bindTransfer } from "../db/lifecycle/bindings";
import { downloadComplete, assertDownloadIdentity } from "./download-lifecycle";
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

  // A native registration can be observed without granting the legacy
  // importer access to it. Use the same custody and consumers as collection.
  stewardship(clientId: string, infoHash: string) {
    const row = typedGet(this.db, sql<{book_row:string}>`SELECT ${sql.raw(bookRow)} AS book_row
      FROM ${sql.raw(torrentRecords)} t JOIN ${sql.raw(bookRegistrationSql())} b ON b.torrent_id=t.id
      WHERE t.client_id=${clientId} AND t.native_id=${infoHash} AND b.consumers_complete`);
    if (!row) return null;
    const binding: Record<string,unknown> = JSON.parse(row.book_row);
    return binding.backend===null ? binding : this.get(infoHash);
  }

  get(infoHash: string): BookTorrentBinding | null {
    const rows = typedAll(this.db, sql<Omit<BookTorrentBinding, "releaseIds"> & {release_ids: string; consumers_complete: number}>`${sql.raw(bindingSelect())} WHERE t.native_id=${infoHash.toLowerCase()} LIMIT 2`);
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
    layout: "canonical" | ReturnType<typeof inspectMetainfo>["files"];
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
      !input.layout ||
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
    if (existing && !isDeepStrictEqual(this.layout(existing), input.layout))
      throw new Error("Transfer layout changed");
    const record = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve({ clientId: input.clientId, nativeId: hash },
      { rootId: "books", relativePath: hash }, input.offerKey ?? "", { backend: "transmission", root_path: input.rootPath,
        root_token: input.rootToken, ownership_tag: "Podible Books" });
    const inventory = new InventoryStore(this.db);
    inventory.claimCustody(record.transfer_id, "book:" + input.bookId);
    if (!existing) inventory.pinLayout(record.transfer_id, input.layout);
    return this.get(hash)!;
    }).immediate();
  }

  layout(binding: BookTorrentBinding) {
    const layout = InventoryStore.layout(this.db, binding.client_id, binding.info_hash);
    if (!layout) throw new Error("Missing approved file list for managed book torrent");
    return layout;
  }

  members(binding: BookTorrentBinding) {
    const files = this.layout(binding);
    if (files === "canonical") throw Error("Missing canonical download manifest");
    return files;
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
  inspect(infoHash: string, placement?: string): Promise<TorrentSnapshot>;
  getImportSource(infoHash: string, assertActive?: () => void, sealed?:SealedSource): Promise<{basePath:string;selectedPaths:string[]}>;
}

type BindingLookup = {
  readonly bookTorrents: Pick<BookTorrentsRepo, "get">;
  readonly bookReleases: Pick<BookReleases, "get">;
};
type MemberCheck = Pick<BindingLookup, "bookTorrents"> & {
  readonly releaseHealth: Pick<ReleaseHealthRepo, "assertEligible">;
};
type MemberInventory = BindingLookup & MemberCheck & { readonly bookTorrents: Pick<BookTorrentsRepo, "members"> };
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

export async function managedBookRoot(libraryRoot: string) {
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

export async function validateDirectory(binding: BookTorrentBinding, create = false) {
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

export async function validateDownloadTree(
  directory: string,
  metadata: ReturnType<typeof inspectMetainfo>,
  contentRoot: string,
) {
  const plan = await readCanonicalDownload(contentRoot,directory);
  const resolve = resolveDownloadMembers(contentRoot,directory,plan);
  const files = new Map(metadata.files.map(file => [file.path,file.size]));
  const directories = new Set<string>();
  for (const name of files.keys())
    for (let i=name.indexOf("/"); i>=0; i=name.indexOf("/",i+1)) directories.add(name.slice(0,i));
  const walk = async (relative: string) => {
    for (const entry of await fs.readdir(path.join(directory, relative), {
      withFileTypes: true,
    })) {
      if (!relative && entry.name === ".podible-book-torrent.json") continue;
      const name = relative ? relative + "/" + entry.name : entry.name;
      const absolute = path.join(directory, name);
      if (entry.isSymbolicLink()) {
        if (!files.has(name) || !plan) throw new Error("Unsafe managed book download file");
        await resolve(absolute,plan.sealed ? files.get(name) : undefined);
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

function bookLayout(binding:BookTorrentBinding) {
  return {rootId:binding.root_id,downloadRoot:binding.root_path,owner:"Podible Books",
    contentRoot:bookContentRoot(path.resolve(binding.root_path,"../.."))};
}

function downloadBinding(repo: BindingLookup, hash:string, releaseId?:number) {
  const binding = repo.bookTorrents.get(hash);
  if (!binding || !binding.releaseIds.length || (releaseId !== undefined && !binding.releaseIds.includes(releaseId)) ||
      binding.releaseIds.some(id => {
        const release = repo.bookReleases.get(id);
        return release?.book_id !== binding.book_id || release.info_hash.toLowerCase() !== binding.info_hash;
      }))
    throw new Error("Book torrent release binding is missing or changed");
  return binding;
}

export function bookTransfer(repo: BindingLookup, release:{info_hash:string;id:number}) {
  const binding = downloadBinding(repo,release.info_hash,release.id);
  return {binding,ref:refFor(binding),location:locationFor(binding)};
}

async function bookStorage(binding:BookTorrentBinding) {
  return {contentRoot:bookContentRoot(path.resolve(binding.root_path,"../..")),
    sourceRoot:await validateDirectory(binding)};
}

function observationClient(binding:BookTorrentBinding,client:TorrentClient,active:()=>void):
  Pick<TorrentClient,"id"|"inspect"|"inspectGroup"|"resume"|"resumeWhenStable"|"sealDownload"> {
  const ref = refFor(binding);
  function pinned(value:TorrentRef) {
    if (value.clientId !== ref.clientId || value.nativeId !== ref.nativeId) throw Error("Book transfer changed");
    return {...ref};
  }
  async function observe<T>(call:()=>Promise<T>) {
    active();
    try { return await call(); } finally { active(); }
  }
  return {
    id:client.id,
    inspect:(value,files)=>observe(()=>client.inspect(pinned(value),files)),
    inspectGroup:client.inspectGroup && (refs=>observe(()=>client.inspectGroup!(refs))),
    ...scopedDownloadControls(client,{active,owned(value) {
      pinned(value);
      return locationFor(binding);
    }}),
  };
}

export function bookMember(repo: MemberCheck, binding:BookTorrentBinding, active:()=>void,
  record:(row:TorrentSnapshot)=>void, override?:TorrentClient) {
  const client = observationClient(binding,clientFor(binding,override),active);
  return registeredMember({
    client,ref:refFor(binding),location:locationFor(binding),
    storage:bookLayout(binding),directory:() => validateDirectory(binding),
    assertActive() {
      active();
      repo.releaseHealth.assertEligible("",binding.info_hash);
      const current = repo.bookTorrents.get(binding.info_hash);
      if (!current || current.registrationId !== binding.registrationId || current.root_token !== binding.root_token ||
          current.root_path !== binding.root_path || current.client_id !== binding.client_id ||
          current.relative_path !== binding.relative_path) throw Error("Book transfer moved before resume");
    },
    record,
  });
}

export function bookDownloadClient(
  repo: MemberInventory,
  override?: TorrentClient,
  releaseId?: number,
): BookDownloadClient {
  const bindingFor = (hash:string) => downloadBinding(repo,hash,releaseId);
  return {
    async inspect(hash, placement) {
      // A lifecycle registration owns the exact placement in the successful
      // add receipt. It grants observation only, never legacy import or control.
      if (placement !== undefined) {
        const {client:clientId,root,target} = z.object({
          client:z.string().min(1),root:z.string(),target:z.string().regex(/^release-[a-f0-9]{64}$/),
        }).parse(JSON.parse(placement));
        const directory=path.join(root,target);
        if (!/^[a-f0-9]{40}$/.test(hash) || !path.isAbsolute(root) || await fs.realpath(directory)!==directory)
          throw Error("Moved managed book transfer");
        const client=override ?? managedBookTransmission(root);
        if (client.id!==clientId) throw Error("Book transfer client changed");
        const ref={clientId,nativeId:hash};
        const snapshot=await client.inspect(ref);
        assertDownloadIdentity(snapshot,ref,{rootId:"books",relativePath:target});
        if (snapshot.integrityError || await fs.realpath(directory)!==directory)
          throw Error("Unverified managed book transfer");
        return snapshot;
      }
      const binding = bindingFor(hash);
      const snapshot = await clientFor(binding, override).inspect(
        refFor(binding),
      );
      assertDownloadIdentity(snapshot,refFor(binding),locationFor(binding));
      return snapshot;
    },
    async getImportSource(hash, assertActive, sealed) {
      repo.releaseHealth.assertEligible("", hash);
      const binding = bindingFor(hash);
      const client = clientFor(binding, override);
      const observation = observationClient(binding,client,assertActive ?? (()=>{}));
      const snapshot = await observation.inspect(refFor(binding));
      assertDownloadIdentity(snapshot,refFor(binding),locationFor(binding));
      if (!downloadComplete(snapshot))
        throw new Error("Managed book download is not complete");
      const {sourceRoot:directory,contentRoot} = await bookStorage(binding);
      assertActive?.();
      if (sealed) {
        const changed = "Book registration changed after sealing";
        if (sealed.sourceRoot !== directory || sealed.contentRoot !== contentRoot) throw Error(changed);
        verifyCompletion(snapshot,sealed.row,!!(sealed.row.seedOnly || sealed.reservation && snapshot.registrationDigest),changed);
      }
      const canonical = sealed ? await readCanonicalDownload(contentRoot,directory)
        : await sealObservedDownload(contentRoot,directory,observation,snapshot,assertActive);
      if (sealed && (!isDeepStrictEqual(canonical,sealed.reservation) || (canonical && !canonical.sealed)))
        throw Error("Book reservation changed after sealing");
      assertActive?.();
      const files = await client.files(refFor(binding));
      assertActive?.();
      if (!files.length) throw new Error("Managed book torrent has no files");
      const roots = {downloads:binding.root_path,contentRoot,sourceRoot:directory};
      if (canonical) {
        await adoptReservedMembers({...roots,reservation:canonical,initial:files,
          active:assertActive ?? (() => {}),files:() => client.files(refFor(binding))});
      } else {
        await inspectDownloadMembers({...roots,files,manifest:repo.bookTorrents.members(binding)});
      }
      const selectedPaths = files.map(file => file.path);
      assertActive?.();
      repo.releaseHealth.assertEligible("", hash);
      return { basePath: directory, selectedPaths };
    },
  };
}
