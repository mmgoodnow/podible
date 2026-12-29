import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { assertPositiveInt } from "../db/positive-id";
import { PublicationReviews } from "@podible/lifecycle/publication-reviews";
import { InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { BookVersions, editionRows } from "../db/lifecycle/book-versions";
import { bookOutput, bookProducer, editionPublisher, recordBookOutput, type EditionPublisher } from "../db/lifecycle/book-outputs";
import { availableVersion, bookPublicationGuard, isBookEditionBlocked, readBookEditions, selectedRecording } from "../db/lifecycle/book-editions";
import { NotificationOutbox } from "../notifications/outbox";
import { z } from "zod";
import { claimAssetFiles, type AssetFileClaim } from "../media/file-inventory";
import { Database } from "bun:sqlite";
import { nowIso } from "../db";
import { immediateTransaction } from "../db-transaction";
import type { AssetFileRow, AssetRow, ManifestationKind, ManifestationRow } from "../app-types";

type AddAssetInput = {
  bookId: number;
  kind: "single" | "multi";
  mime: string;
  totalSize: number;
  durationMs?: number | null;
  sourceReleaseId?: number | null;
  // Assets are containers inside a manifestation. Callers must create or
  // choose the manifestation explicitly before inserting an asset; otherwise
  // a lost handoff silently creates poisoned edition state.
  manifestationId: number;
  sequenceInManifestation?: number;
  importNote?: string | null;
  importKey?: string;
  producerJobId?: number;
  producerPart?: number;
  files: AssetFileClaim[];
};

type AddManifestationInput = {
  bookId: number;
  kind: ManifestationKind;
  label?: string | null;
  editionNote?: string | null;
  selectionNote?: string | null;
  language?: string | null;
  durationMs?: number | null;
  totalSize?: number;
  preferredScore?: number;
};

function assetRow(row: Omit<AssetRow, "kind" | "manifestation_preferred_score"> & {
  kind: string; manifestation_preferred_score?: number | null;
}): AssetRow {
  const { manifestation_preferred_score, ...rest } = row;
  return { ...rest, kind: z.enum(["single", "multi"]).parse(row.kind),
    ...(manifestation_preferred_score == null ? {} : { manifestation_preferred_score }) };
}

function edition(row: Omit<ManifestationRow, "kind"> & { kind: string }): ManifestationRow {
  return { ...row, kind: z.enum(["audio", "ebook"]).parse(row.kind) };
}

export class BookAssets {
  get reviews() { return new PublicationReviews(this.db, this.beforeWrite); }

  constructor(private readonly db: Database, private readonly beforeWrite: () => void,
    private readonly hasActiveWork: (id: number) => boolean) {}

  private writeManifestation<T>(write: (versions: BookVersions) => T): T {
    return this.db.transaction(() => {
      this.beforeWrite();
      return write(new BookVersions(this.db));
    }).immediate();
  }

  isManifestationBlocked(manifestationId: number) {
    return isBookEditionBlocked(this.db, manifestationId);
  }

  addAsset(input: AddAssetInput, aliases?: readonly string[]): AssetRow {
    assertPositiveInt(input.bookId);
    if (input.files.length === 0) {
      throw new Error("Asset requires at least one file");
    }
    const now = nowIso();
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const producer = input.producerJobId;
      const part = input.producerPart ?? 0;
      if (!Number.isSafeInteger(part) || part < 0 || (part && !producer)) throw Error("Invalid contribution");
      const importKey = producer === undefined ? input.importKey : part ? `import:${producer}:${part}` : `import:${producer}`;
      if (input.importKey !== undefined && input.importKey !== importKey)
        throw new Error("Import key does not match its producer");
      if (importKey) {
        const existing = this.findAssetByImportKey(importKey);
        if (existing) {
          if (
            existing.book_id !== input.bookId ||
            existing.source_release_id !== (input.sourceReleaseId ?? null) ||
            existing.manifestation_id !== input.manifestationId ||
            existing.sequence_in_manifestation !== (input.sequenceInManifestation ?? 0) ||
            (producer !== undefined && this.findAssetByProducer(producer,part)?.id !== existing.id)
          )
            throw new Error("Import identity reused for another container");
          return existing;
        }
      }
      const rawManifestationId = input.manifestationId;
      if (rawManifestationId == null) {
        throw new Error("Asset requires an explicit manifestation");
      }
      const manifestationId = rawManifestationId;
      assertPositiveInt(manifestationId);
      const manifestation = this.getManifestation(manifestationId);
      if (!manifestation || manifestation.book_id !== input.bookId) {
        throw new Error(`Asset requires a manifestation for book ${input.bookId}`);
      }
      const versions = new BookVersions(this.db);
      if (input.sourceReleaseId != null) versions.requireSource(manifestation, input.sourceReleaseId);
      const sequence = input.sequenceInManifestation ?? 0;
      const publication = manifestation.preferred_score >= 0
        ? bookPublicationGuard(this.db, input.bookId, manifestation.kind) : null;

      const row = typedGet(this.db, dbSql.insertInto("assets").values({
        book_id: input.bookId, kind: input.kind, mime: input.mime, total_size: input.totalSize, duration_ms: input.durationMs ?? null,
        source_release_id: input.sourceReleaseId ?? null, manifestation_id: manifestationId, sequence_in_manifestation: sequence,
        import_note: input.importNote?.trim() || null, created_at: now, updated_at: now, import_key: importKey ?? null,
      }).returningAll());
      if (!row) throw new Error("Asset insert returned no row");
      if (producer !== undefined) row.contribution_id = recordBookOutput(this.db, producer, row.id, part);
      const asset = assetRow(row);

      const add = claimAssetFiles(this.db, asset.id, input.files, now);
      versions.editContainer(manifestation, asset, { add }, aliases);

      this.updateEdition(manifestation, versions, true);
      typedRun(this.db, dbSql.updateTable("books").set({
        updated_at: now,
        duration_ms: sql<number | null>`COALESCE((SELECT m.duration_ms FROM manifestation_keys m
          JOIN lifecycle_publications p ON p.version_id=m.version_id AND p.status='active'
          WHERE m.id=${manifestation.id} AND p.item_id='audio:'||m.book_id), duration_ms)`,
      }).where("id", "=", input.bookId));
      // A report may have invalidated an earlier part since it was added.
      if (publication) {
        if (this.isManifestationBlocked(manifestation.id))
          throw new Error("Book contains a confirmed defective release");
        publication.verify();
      }

      return asset;
    });
  }

  addManifestation(input: AddManifestationInput): ManifestationRow {
    return this.writeManifestation(versions => {
      assertPositiveInt(input.bookId);
      const now = nowIso();
      const facts = {
        book_id: input.bookId, kind: input.kind, label: input.label ?? null, edition_note: input.editionNote ?? null,
        selection_note: input.selectionNote?.trim() || null, language: input.language?.trim().toLowerCase() || null,
        duration_ms: input.durationMs ?? null, total_size: input.totalSize ?? 0,
        preferred_score: input.preferredScore ?? 0, updated_at: now,
      };
      const row = this.getManifestation(versions.create(facts, now));
      if (!row) throw new Error("Manifestation insert returned no row");
      return edition(row);
    });
  }

  findAssetByImportKey(key: string): AssetRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("assets").selectAll().where("import_key", "=", key));
    return row && assetRow(row);
  }

  findAssetByProducer(jobId: number, part=0): AssetRow | null {
    assertPositiveInt(jobId);

    const row = bookOutput(this.db, jobId, part);
    return row && assetRow(row);
  }

  producerForAsset(assetId: number): number | null {
    assertPositiveInt(assetId);
    return bookProducer(this.db, assetId);
  }

  editionPublisher(input: Parameters<typeof editionPublisher>[1]) {
    return editionPublisher(this.db,input);
  }

  getManifestation(manifestationId: number): ManifestationRow | null {
    assertPositiveInt(manifestationId);
    const row = typedGet(this.db, dbSql.selectFrom(editionRows(this.db)).selectAll().where("id", "=", manifestationId));
    return row && edition(row);
  }

  private notifyEdition(bookId:number, version:string, item:string, label:string) {
    const book = typedGet(this.db, dbSql.selectFrom("books").select("title").where("id","=",bookId));
    if (!book) throw new Error("Missing published book");
    const title = book.title + " (" + label + ")";
    // The same recording may also be the first ordinary audiobook. Use
    // one event per version, even if both items were fulfilled together.
    new NotificationOutbox(this.db,this.beforeWrite).fulfilled(version,
      { title:"Book available in Podible",message:title },[{item,title}],"Podible");
  }

  private preference(id:number, score:number) {
    if (!Number.isSafeInteger(score)) throw Error("Invalid manifestation preference");
    typedRun(this.db, dbSql.updateTable("manifestation_keys").set({ preferred_score: score, updated_at: nowIso() }).where("id", "=", id));
  }

  promoteLocal(edition:ManifestationRow, verified:readonly string[], writer?:number) {
    if (!this.db.inTransaction || edition.preferred_score !== PENDING_EDITION_SCORE)
      throw Error("Local publication requires a staged edition");
    const item = edition.kind+":"+edition.book_id;
    const publisher = writer === undefined ? {item,version:"book:"+edition.id,acquisition:null}
      : this.editionPublisher({edition:edition.id,writers:[writer],direct:"manual"});
    if (!publisher) throw Error("Missing local import authority");
    if (this.isManifestationBlocked(edition.id)) throw Error("Book contains a confirmed defective release");
    this.stageSelection(edition,publisher,[item]);
    return this.settleSelection(edition,verified,null,"initial");
  }

  stageSelection(edition:ManifestationRow,{version,item,acquisition}:Omit<EditionPublisher,"acquisition"> & {acquisition:string|null},
    wanted:readonly string[]) {
    if (version!=="book:"+edition.id || item!==edition.kind+":"+edition.book_id ||
        wanted.some(id=>id!==item && (edition.kind!=="audio" || !id.startsWith(item+":"))))
      throw Error("Mismatched edition publisher");
    this.db.transaction(()=>{
      this.beforeWrite();
      const store = new VersionStore(this.db), scope = "selection:"+version;
      if (store.isPublicationReplay(scope,version,wanted,acquisition,0)) return;
      for (const id of wanted) if (id!==item) store.share(version,item,id);
      store.ensureScope(scope);
      store.begin(scope,0,nowIso(),version,wanted,acquisition);
    }).immediate();
  }

  settleSelection(edition:ManifestationRow, verified:readonly string[], incumbent:number|null,
    quality:"initial"|"replacement"|"denied", performance?:{key:string;label:string;includeDefault:boolean}) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const {id,book_id,kind} = edition;
      const item = kind+":"+book_id, version = "book:"+id, scope = "selection:"+version;
      const store = new VersionStore(this.db);
      const batch = VersionStore.batch(this.db,scope,version);
      if (!batch) {
        if (quality==="denied") return false;
        throw Error("Missing staged edition");
      }
      const wanted = batch.items;
      if (quality!=="denied" && batch.publisher)
        for (const id of wanted) if (id!==item) store.coverPolicy(version,item,id,batch.publisher);
      const first = quality==="denied" ? null : store.promote({
        version,fence:batch,verified,wanted,quality,
        expected:wanted.map(id=>({id,active:incumbent===null ? null : "book:"+incumbent})),
      });
      store.close(scope,version);
      if (!first) {
        if (quality==="initial") this.preference(id,-1);
        return false;
      }
      const primary = wanted.includes(item);
      const score = quality==="initial" ? 0 : Math.max(0,...this.listManifestationsByBook(book_id)
        .filter(row=>row.kind===kind).map(row=>row.preferred_score))+1;
      this.preference(id,primary ? score : -1);
      if ((primary && this.editions(book_id)[kind]?.manifestation.id !== id) || this.isManifestationBlocked(id))
        throw Error("Verified edition unavailable");
      if (primary && kind === "audio")
        typedRun(this.db, dbSql.updateTable("books").set({
            duration_ms: dbSql.selectFrom("manifestation_keys").select("duration_ms").where("id", "=", id),
          }).where("id", "=", book_id));
      for (const key of first) this.notifyEdition(book_id,version,key,
        key===item ? (kind==="audio" ? "audiobook" : "ebook") : performance!.label);
      return true;
    });
  }

  setManifestationPreference(manifestationId: number, score: number): void {
    this.writeManifestation(versions => {
      assertPositiveInt(manifestationId);
      const manifestation = this.getManifestation(manifestationId);
      if (!manifestation) throw new Error("Manifestation not found");
      if (score > manifestation.preferred_score && this.isManifestationBlocked(manifestationId))
        throw new Error("Book contains a confirmed defective release");
      const publication = bookPublicationGuard(this.db, manifestation.book_id, manifestation.kind);
      this.preference(manifestationId,score);
      versions.refresh(manifestation);
      publication.verify();
    });
  }

  ensureManifestation(key: string, input: AddManifestationInput): ManifestationRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const saved = typedGet(this.db, dbSql.selectFrom(editionRows(this.db)).selectAll().where("acquisition_key", "=", key));
      const existing = saved && edition(saved);
      if (existing) {
        if (existing.book_id !== input.bookId || existing.kind !== input.kind)
          throw new Error("Acquisition identity reused for another manifestation");
        return existing;
      }
      const manifestation = this.addManifestation(input);
      const table = "manifestation_keys";
      typedRun(this.db, dbSql.updateTable(table).set({ acquisition_key: key }).where("id", "=", manifestation.id));
      return manifestation;
    });
  }

  selectedRecording(bookId:number, policy:string, manifestation:number) {
    return selectedRecording(this.db,bookId,policy,manifestation);
  }

  editions(bookId: number) {
    assertPositiveInt(bookId);
    return readBookEditions(this.db, bookId);
  }

  listManifestationsByBook(bookId: number): ManifestationRow[] {
    assertPositiveInt(bookId);
    return typedAll(this.db, dbSql.selectFrom(editionRows(this.db)).selectAll().where("book_id", "=", bookId)
      .orderBy("preferred_score", "desc").orderBy("created_at", "desc").orderBy("id", "desc")).map(edition);
  }

  listAssetsByManifestation(manifestationId: number): AssetRow[] {
    assertPositiveInt(manifestationId);
    return typedAll(this.db, dbSql.selectFrom("assets").selectAll().where("manifestation_id", "=", manifestationId)
      .orderBy("sequence_in_manifestation").orderBy("id")).map(assetRow);
  }

  getManifestationWithContainers(
    manifestationId: number
  ): { manifestation: ManifestationRow; containers: Array<{ asset: AssetRow; files: AssetFileRow[] }> } | null {
    const manifestation = this.getManifestation(manifestationId);
    if (!manifestation) return null;
    const option = this.editions(manifestation.book_id).options.find(entry => entry.manifestation.id === manifestationId);
    if (!option) return null;
    const containers = option.containers.map((asset) => ({ asset, files: this.getAssetFiles(asset.id) }));
    return { manifestation: option.manifestation, containers };
  }

  private updateEdition(edition: ManifestationRow, versions: BookVersions, added = false) {
    typedRun(this.db, sql`UPDATE manifestation_keys SET (duration_ms,total_size,updated_at)=(
      SELECT CASE WHEN SUM(duration_ms)>0 THEN SUM(duration_ms) END,COALESCE(SUM(total_size),0),${nowIso()}
      FROM assets WHERE manifestation_id=${edition.id}) WHERE id=${edition.id}`);
    if (edition.preferred_score >= 0) versions.refresh(edition, added);
  }

  pruneEmptyManifestationIfUnreferenced(manifestationId: number): boolean {
    return this.writeManifestation(versions => {
      assertPositiveInt(manifestationId);
      const manifestation = this.getManifestation(manifestationId);
      if (!manifestation) return false;
      if (typedGet(this.db, dbSql.selectFrom("assets").select("id").where("manifestation_id", "=", manifestationId).limit(1)) ||
          this.hasActiveWork(manifestationId)) {
        return false;
      }
      versions.remove(manifestation);
      return true;
    });
  }

  getAsset(assetId: number): AssetRow | null {
    assertPositiveInt(assetId);
    const row = typedGet(this.db, dbSql.selectFrom("assets").selectAll().where("id", "=", assetId)
      .where(sql<boolean>`(manifestation_id IS NULL OR ${sql.raw(availableVersion("'book:' || manifestation_id"))})`));
    return row && assetRow(row);
  }

  deleteAsset(assetId: number): boolean {
    assertPositiveInt(assetId);
    return this.writeManifestation(versions => {
      const asset = this.getAsset(assetId);
      if (!asset) return false;
      const edition = asset.manifestation_id && this.getManifestation(asset.manifestation_id);
      const publication = edition && bookPublicationGuard(this.db, edition.book_id, edition.kind);
      if (edition) versions.editContainer(edition, asset, {
        remove: this.getAssetFiles(assetId).map(file => "asset:" + file.id),
      });
      const result = typedRun(this.db, dbSql.deleteFrom("assets").where("id", "=", assetId));
      if (edition && !this.pruneEmptyManifestationIfUnreferenced(edition.id)) this.updateEdition(edition, versions);
      if (publication) publication.verify();
      return Number(result.changes) > 0;
    });
  }

  getAssetWithFiles(assetId: number): { asset: AssetRow; files: AssetFileRow[] } | null {
    const asset = this.getAsset(assetId);
    if (!asset) return null;
    const files = this.getAssetFiles(assetId);
    return { asset, files };
  }

  listAssetsByBook(bookId: number): AssetRow[] {
    assertPositiveInt(bookId);
    return typedAll(this.db, dbSql.selectFrom("assets as a").leftJoin(editionRows(this.db), "m.id", "a.manifestation_id")
      .selectAll("a").select("m.preferred_score as manifestation_preferred_score")
      .where("a.book_id", "=", bookId)
      .where(sql<boolean>`(a.manifestation_id IS NULL OR ${sql.raw(availableVersion("'book:' || a.manifestation_id"))})`)
      .orderBy("a.created_at", "desc").orderBy("a.id", "desc")).map(assetRow);
  }

  getAssetFiles(assetId: number): AssetFileRow[] {
    assertPositiveInt(assetId);
    return typedAll(this.db, dbSql.selectFrom("asset_file_keys as k")
      .innerJoin("lifecycle_files as f", "f.id", "k.inventory_id")
      .select(["k.id","k.asset_id","f.path","k.source_path","f.size_bytes as size","k.start","k.end",
        "k.duration_ms","k.title","k.updated_at","k.identity_path"])
      .where("k.asset_id", "=", assetId)
      .orderBy(sql`(SELECT vf.sequence FROM lifecycle_version_files vf
        JOIN manifestation_keys m ON m.version_id=vf.version_id AND vf.item_id=m.kind || ':' || m.book_id
        JOIN assets a ON a.manifestation_id=m.id WHERE a.id=k.asset_id AND vf.file_id=k.inventory_id)`)
      .orderBy("k.start").orderBy("k.id"));
  }

  relocateAssetFile(fileId: number, expectedPath: string, canonicalPath: string): void {
    assertPositiveInt(fileId);

    const checkAlreadyMoved = () => {
      const current = typedGet(this.db, dbSql.selectFrom("lifecycle_files").select("path").where("id", "=", "asset:" + fileId));
      if (current?.path !== canonicalPath) throw new Error("Book file changed during canonical adoption");
    };
    return immediateTransaction(this.db, this.beforeWrite, () => {
      if (!new InventoryStore(this.db).relocate("asset:" + fileId, expectedPath, canonicalPath))
        return checkAlreadyMoved();
      typedRun(this.db, dbSql.updateTable("asset_file_keys")
        .set({ identity_path: sql<string>`COALESCE(identity_path, ${expectedPath})` }).where("id", "=", fileId));
    });
  }

  hasAssetFilePath(filePath: string): boolean {
    return !!typedGet(this.db, dbSql.selectFrom("lifecycle_files as f")
      .innerJoin("asset_file_keys as k", "k.inventory_id", "f.id").select("k.id").where(eb=>eb.or([
        eb("f.path","=",filePath),eb("k.identity_path","=",filePath),
      ])).limit(1));
  }
}
