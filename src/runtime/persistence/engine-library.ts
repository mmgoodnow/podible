import { audioEditionLabels } from "@podible/books/performance";
import { sameGrant, sameImport } from "@podible/engine/demand";
import type { Database } from "bun:sqlite";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll, typedGet } from "@podible/database";
import { assertEligible, InventoryStore, ReleaseStore, provenFiles } from "@podible/lifecycle/store";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { Catalog, Listing, Some } from "@podible/engine/values/evidence";
import type { Binding, File, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import { conflictingBookSource, writeBookRelease } from "../../db/lifecycle/book-attempts";
import { observedTransfer } from "../../db/lifecycle/playback-record";
import { NotificationsRepo } from "../../notifications/repo";
import { NotificationOutbox } from "../../notifications/outbox";
import { fileIdentity, localVersions, readRequest, reservations, type Origin, type Retained } from "./engine-request";
import { activateBook, checkBook } from "./engine-book-output";
import { settings as settingsStore } from "./accounts";
import { reportAttempts } from "./engine-reporting";
import { reconcileViews } from "./engine-view";
import { assertStagedVideo, activateVideo, reconcilePublicationChanges, publishVideo, videoInspection, type VideoClients } from "./engine-video-output";

export type LibraryTarget = {
  acquisition: string; catalog: Catalog; title: string; rootId: "books" | "movies" | "tv";
  book?: { id: number; kind: "audio" | "ebook"; policy?: string };
  retained?: readonly Retained[];
};
export type { Origin } from "./engine-request";

function source(db: Database, request: LibraryTarget, offer: string) {
  const rows = typedAll(db, sql<Origin & { custody: string | null }>`
    SELECT p.acquisition_id AS acquisition, p.transfer_id AS transfer, p.release_id AS release,
      t.offer_key AS offer,t.native_id AS native,c.work_id AS custody
    FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id
    LEFT JOIN lifecycle_transfer_custody c ON c.transfer_id=t.id
    WHERE p.acquisition_id=${request.acquisition} AND t.offer_key=${offer}
      AND t.registration_id IS NOT NULL AND t.client_id<>'' AND t.native_id<>''
      AND t.id='torrent:' || t.client_id || ':' || t.native_id`);
  if (rows.length > 1) throw Error("Ambiguous release origin");
  if (!rows[0]) return;
  // The source pair records which acquisition used the transfer. Its current
  // custodian must still be the same work, even when several viewers share it.
  const { custody, ...origin } = rows[0];
  if (custody !== request.catalog.work) throw Error("Transfer custody changed");
  return origin;
}

// Authorize a targeted recheck only from confirmed loss of this exact
// registration's contribution, within the current live reservation.
export function lostSources(db:Database,acquisition:string,transfer:Transfer) {
  if (!transfer.registration || !transfer.identity || transfer.authority!=="managed") return [];
  const rows=typedAll(db,sql<{id:string;path:string;size:number;origin:string}>`
    SELECT DISTINCT f.id,f.path,f.size_bytes AS size,o.acquisition_id AS origin
    FROM lifecycle_acquisition_items a JOIN lifecycle_items i ON i.id=a.item_id
    JOIN lifecycle_events e ON e.item_id=a.item_id AND e.event='content-lost'
    JOIN lifecycle_files f ON f.id=e.reference
    JOIN (${sql.raw(provenFiles)}) o ON o.item_id=e.item_id AND o.file_id=f.id
    JOIN lifecycle_transfers t ON t.id=o.transfer_id AND t.id=${transfer.id}
    JOIN lifecycle_transfer_custody c ON c.transfer_id=t.id AND c.work_id=i.work_id
    WHERE a.acquisition_id=${acquisition} AND a.reserved=1
      AND t.registration_id IS NOT NULL AND t.client_id=${transfer.placement.client} AND t.native_id=${transfer.identity}
      AND t.location_json->>'$.relativePath'=${transfer.placement.target}
      AND NOT EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers x JOIN lifecycle_acquisitions y ON y.id=x.acquisition_id
        WHERE x.transfer_id=t.id AND y.status='open' AND y.id<>a.acquisition_id)
      AND NOT EXISTS(SELECT 1 FROM lifecycle_publications p JOIN lifecycle_version_files m USING(item_id,version_id)
                     WHERE m.file_id=f.id)
    ORDER BY f.id LIMIT 257`);
  return rows.filter(row=>{
    const previous=observedTransfer(db,row.origin,transfer.id);
    return previous?.registration===transfer.registration && previous?.identity===transfer.identity &&
      previous?.authority==="managed" && previous.release===transfer.release &&
      previous.protection===transfer.protection && fingerprint(previous.placement)===fingerprint(transfer.placement);
  });
}

export function registerTransfer(db: Database, request: LibraryTarget,
  transfer: Transfer, listing: Listing, nativeId: string, guard: () => void) {
  guard();
  if (listing.id !== transfer.release || transfer.authority !== "managed") throw Error("Transfer origin mismatch");
  const { id, placement: { client: clientId, target: relativePath } } = transfer;
  const inventory = new InventoryStore(db);
  const ref = { id, clientId, nativeId, offerKey: listing.id };
  const { rootId } = request;
  inventory.register(ref);
  inventory.registerReservedTransfer(id, clientId, nativeId, JSON.stringify({ rootId, relativePath }), listing.id);
  inventory.claimCustody(id, request.catalog.work);
  const discovery = listing.foundBy[0];
  const provider = "endpoint" in discovery ? discovery.endpoint : discovery.source;
  const offer = "offer:" + listing.id;
  const now = new Date().toISOString();
  new ReleaseStore(db).register({ id: offer, provider, externalId: listing.id });
  let release = source(db, request, listing.id)?.release;
  if (!release && request.book) {
    const book = request.book;
    const bookOffer = writeBookRelease(db, guard, attempts => attempts.create({
      book_id: book.id, media_type: book.kind,
      info_hash: nativeId, title: listing.title, url: "", size_bytes: listing.bytes ?? null,
      provider, provider_guid: listing.id,
    }, "downloading", now, "initial", request.acquisition, request.catalog.items[0]!.id));
    release = "book:" + bookOffer;
  }
  inventory.assign(request.acquisition, ref, release ?? offer, now, offer);
}

// Only materialize the exact observed members the decision selected. A TV
// pack may provide many files, while each episode has its own publication.
export function resolveMembers(db: Database, request: LibraryTarget, version: Version, files: readonly File[]) {
  if (!request.catalog.items.some(item => item.id === version.item)) throw Error("Unreserved publication item");
  const members = version.content.kind === "whole" ? version.content.content :
    version.content.parts.flatMap(part => part.content);
  const selected: File[] = [], origins: Origin[] = [], bindings: Binding[] = [];
  for (const m of members) {
    if (m.role !== "primary") throw Error("Expected a primary publication file");
    const file = files.find(f => f.id === m.file && f.revision === m.revision);
    if (!file) throw Error("Missing publication binding");
    const offer = m.reading.input.release;
    const retained = request.retained?.find(r => r.file.id === file.id && r.file.revision === file.revision);
    const origin = retained?.offer===offer ? retained.origin : source(db, request, offer);
    if (retained && retained.offer!==offer) {
      const transfer=origin && observedTransfer(db,request.acquisition,origin.transfer);
      if (transfer?.protection!=="read-only" || transfer.authority!=="managed" || transfer.state!=="seeding" ||
          transfer.release!==offer || !transfer.bindings.some(b=>b.index===m.index && b.file===file.id && b.revision===file.revision))
        throw Error("Reused file belongs to another release");
    }
    if (!origin) throw Error("Missing registered transfer");
    const prior = selected.findIndex(f => f.id === file.id);
    if (prior >= 0) {
      if (prior !== selected.length - 1 || bindings[prior]!.index !== m.index ||
          selected[prior]!.revision !== file.revision || origins[prior]!.release !== origin.release)
        throw Error("Inconsistent repeated publication file");
      continue;
    }
    // A retained member is read via its managed object. Its immutable
    // inspection identity still includes the original transfer path.
    selected.push(retained?.offer===offer ? retained.file : file);
    origins.push(origin);
    bindings.push({ index: m.index, file: m.file, revision: m.revision });
  }
  const [first, ...rest] = bindings;
  if (!first) throw Error("No publication files");
  const ordered: Some<Binding> = [first, ...rest];
  const identities = selected.map(f => fileIdentity(f, request.retained?.find(r => r.file.id === f.id)?.path));
  return { origins, selected, bindings: ordered, evidence: fingerprint([version.id, version.item, ordered, identities]) };
}

export function queueNotice(db: Database, request: LibraryTarget, notice: Notice,
  guard: () => void, destination: "Plex" | "Podible") {
  guard();
  const userId = Number(notice.actor);
  const published = reservations(db, request.acquisition).filter(row => row.publisher === request.acquisition);
  const claimant = published.find(row => row.item === notice.item &&
      row.created && Date.parse(row.created) === notice.generation && (row.user === null ? row.request : String(row.user)) === notice.actor);
  if (!claimant?.request) throw Error("Notice outside the acquisition audience");
  const id = fingerprint([claimant.request, claimant.work, claimant.format, notice.actor, notice.generation,
    ...(request.book?.policy ? [request.book.policy] : [])]);
  if (destination === "Plex") {
    // Each receipt authorizes one direct recipient. A viewer who also
    // watches the title consumes their watch with their own receipt.
    const notifications = new NotificationsRepo(db, guard);
    const direct = published.filter(row => row.source === "direct" && row.user !== null);
    const requested = direct.filter(row => row.user === userId);
    const audience = {
      acquisition: request.acquisition,
      recipient: requested.length ? { id, userId, items: new Set(requested.map(row => row.item)) } : undefined,
      deferred: new Set(direct.filter(row => row.user !== userId).map(row => row.user!)),
    };
    const target = Number(notice.item.split(":")[1]);
    if (request.rootId === "movies") return notifications.moviePublished(target, audience);
    const episodes = new Set(published.map(row => Number(row.item.split(":")[2])));
    return notifications.tvPublished(target, audience, [...episodes]);
  }
  const title = request.title;
  new NotificationOutbox(db, guard).enqueue(id, { title, message: title + " is available" },
    Number.isSafeInteger(userId) ? [{ id, userId, title, episode: null }] : [],
    new Date().toISOString(), destination);
}

export function library(db: Database, acquisitionId: string, settings: AppSettings, clients: VideoClients = {}, check: () => void) {
  const request = readRequest(db, acquisitionId, true);
  const { catalog, demands, active, format, files, inspections, extents, defects } = request;
  const inspection = request.book ? undefined : videoInspection(clients, check);
  const projection: LibraryTarget = {
    acquisition: request.acquisition, catalog, retained: request.retained,
    title: request.performance ? request.title + " (" + audioEditionLabels[request.performance.edition] + ")" : request.title,
    rootId: request.book ? "books" : request.movie ? "movies" : "tv",
    book: request.book ? { id: request.workId, policy: request.performance?.policy, kind: request.stored === "audio" ? "audio" : "ebook" } : undefined,
  };
  const current = () => {
    check();
    const latest = readRequest(db, acquisitionId);
    const authorized = request.importGrant || latest.importGrant
      ? sameImport(request.importGrant,latest.importGrant) : sameGrant(demands, latest.demands);
    if (latest.catalog.revision !== catalog.revision || !authorized ||
        fingerprint([latest.active, latest.files, latest.inspections, latest.extents, latest.defects]) !==
        fingerprint([active, files, inspections, extents, defects])) throw Error("Changed publication authority");
    return latest;
  };
  function localSource(version:Version) {
    const from=version.reusedFrom;
    if (!from) return;
    const [match]=localVersions(db,request,from.item);
    if (match && !match.facts.blocked && match.facts.subject===catalog.items.find(i=>i.id===version.item)?.subject &&
        match.storage===from.publication && match.facts.revision===from.revision &&
        fingerprint(match.facts.version.content)===fingerprint(version.content)) return match;
  }
  function shared(version:Version) {
    if (!version.reusedFrom) return;
    const match=localSource(version);
    if (!match) throw Error("Reused publication changed before activation");
    return match;
  }
  function members(version:Version,files:readonly File[]) {
    const local=shared(version);
    return {...resolveMembers(db,local ? {...projection,retained:local.retained} : projection,version,files),
      shared:local && {version,storage:local.storage}};
  }
  function verify(version:Version,publication:Publication,files:readonly File[]) {
    const { origins, selected, bindings, evidence } = members(version, files);
    // A report may have invalidated a source since inspection. Check
    // every contribution again under the same transaction as activation.
    for (const source of origins) {
      if (defects.some(d => d.item === version.item && (d.source?.release === source.offer || d.source?.identity === source.native)))
        throw Error("Reported source cannot repair its own version");
      assertEligible(db, source.offer, source.native);
    }
    if (publication.result.kind !== "ready" || publication.version !== version.id ||
        publication.id !== fingerprint([publication.destination, version.id, bindings]) ||
        fingerprint(publication.bindings) !== fingerprint(bindings)) throw Error("Publication binding changed");
    const proof = JSON.parse(publication.result.proof);
    if (proof.id !== publication.id || proof.evidence !== evidence) throw Error("Stale destination proof");
    return { version, publication, files: selected, origins, proof: proof.output };
  }
  const guard = () => {
    if (!db.inTransaction) throw Error("Library projection requires a fenced transaction");
  };
  return {
    catalog, demands, active, format, files, inspections, extents, defects, searchOptions: request.searchOptions,
    local:()=>localVersions(db,request).map(l=>l.facts),
    currentLocal:(version:Version)=>!!localSource(version),
    selected: request.selected, importGrant: request.importGrant, withdrawn: request.withdrawn, released: request.released, restored: request.restored, profile: request.profile, readProperties: inspection?.readProperties,
    lostSources:(transfer:Transfer)=>lostSources(db,acquisitionId,transfer),
    maximumBytes() {
      const {rootId}=projection;
      if (rootId==="books") return;
      const live=settingsStore(db,check).readSettings();
      if (!live) throw Error("Unavailable download settings");
      return live[rootId].maximumReleaseBytes ?? undefined;
    },
    conflictingRegistration(key: string, hash: string) {
      if (projection.book) return conflictingBookSource(db, acquisitionId, projection.book.kind, key, hash);
      // A registered source serving another policy cannot be added again,
      // even when that publication no longer has sufficient proof for sharing.
      return !!typedGet(db,sql<{found:number}>`
        SELECT 1 AS found FROM lifecycle_transfers t
        JOIN lifecycle_version_origins o ON o.transfer_id=t.id
        JOIN lifecycle_publications p ON p.version_id=o.version_id AND p.status='active'
        JOIN lifecycle_items i ON i.id=p.item_id
        JOIN lifecycle_items wanted ON wanted.work_id=i.work_id AND wanted.format=i.format
          AND wanted.policy_key<>i.policy_key
        WHERE wanted.id=${catalog.items[0].id} AND t.registration_id IS NOT NULL
          AND t.native_id=${hash.toLowerCase()} LIMIT 1`);
    },
    ...(!request.book && {
      publicationSource: "plex:"+(request.movie ? settings.movies : settings.tv).plexSectionId,
      reconcilePublicationChanges: reconcilePublicationChanges.bind(null,db,request,settings,check),
    }),
    report: reportAttempts.bind(null, db, acquisitionId, projection.book?.kind ?? (request.movie ? "movie" : "tv"), request.target),
    register(transfer: Transfer, listing: Listing, nativeId: string) {
      registerTransfer(db, projection, transfer, listing, nativeId, guard);
    },
    async publish(version: Version, files: readonly File[], destination: string, versions: readonly Version[], recovering=false): Promise<Publication> {
      // Publication can wait on storage or a destination. Recheck each live
      // source at those boundaries. Retained objects have their own proof
      // and can outlive the original download.
      const live = new Map<string, Origin>();
      const resolve = (candidate: Version) => {
        const resolved = members(candidate,files);
        for (const origin of resolved.origins)
          if (origin.acquisition === acquisitionId) live.set(origin.offer, origin);
        return resolved;
      };
      const checkPublication = () => {
        current();
        shared(version);
        for (const origin of live.values()) {
          const latest = source(db, projection, origin.offer);
          if (latest?.transfer !== origin.transfer || latest.release !== origin.release)
            throw Error("Publication source changed");
        }
      };
      const { selected, bindings, evidence } = resolve(version);
      const id = fingerprint([destination, version.id, bindings]);
      // A newly downloaded pack is recorded together. A reused physical
      // file must also have a stable name before its first member is scanned.
      const output = request.book ? await checkBook(db, settings.libraryRoot, request, version, selected, checkPublication)
        : await publishVideo(db, request, settings, clients, inspection!, version,
            versions.filter(v => v.status === "private" && v.reusedFrom?.publication===version.reusedFrom?.publication &&
              (!v.reusedFrom || (v.content.kind==="whole" && v.content.content[0].file===selected[0]!.id))).map(v => {
              const member = resolve(v);
              if (member.selected.length !== 1) throw Error("Inconsistent video pack");
              return { item: v.item, file: member.selected[0]!, origin: member.origins[0]!,shared:member.shared };
            }), { current: checkPublication, check }, recovering);
      checkPublication();
      const proof = JSON.stringify({ id, evidence, output });
      return { id, destination, version: version.id, bindings, result: output === null
        ? { kind: "pending" } : { kind: "ready", proof, at: new Date().toISOString() } };
    },
    async restorePublication(version:Version,publication:Publication,files:readonly File[]) {
      if (request.book) return;
      const {proof}=verify(version,publication,files);
      const family=request.movie ? "movie" : "tv";
      await reconcileViews(db,family,settings,check,{
        publication:publication.id,item:version.item,version:proof.id,
        verify(entry) {
          current();
          const verified=verify(version,publication,files);
          assertStagedVideo(db,request,settings,verified,entry,check);
          return fingerprint([verified.proof,verified.origins]);
        },
      });
    },
    activate(batch: readonly { version: Version; publication: Publication; previous: string | null }[], files: readonly File[]) {
      guard();
      const incumbents = current().active;
      const verified = batch.map(({ version, publication, previous }) => {
        if ((incumbents.find(v => v.item === version.item)?.id ?? null) !== previous)
          throw Error("Activation would replace a different version");
        return verify(version,publication,files);
      });
      if (!request.book) return activateVideo(db, request, verified, guard);
      const book = verified[0]!;
      // A single publication may satisfy the named and general slots, but
      // only if the engine activated both with exactly the same evidence.
      const items = verified.map(v => v.version.item);
      if (!book || new Set(items).size !== items.length || verified.some(v =>
          fingerprint([v.files,v.origins,v.proof]) !== fingerprint([book.files,book.origins,book.proof])))
        throw Error("Inconsistent book publication");
      activateBook(db, request, book.version, items, book.files, book.origins, book.publication, book.proof, guard);
    },
    notify(notice: Notice) {
      queueNotice(db, projection, notice, guard, request.book ? "Podible" : "Plex");
    },
  };
}
