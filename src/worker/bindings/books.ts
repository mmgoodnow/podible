import { isDeepStrictEqual } from "node:util";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { z } from "zod";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { bookSearchOptions, directedSearch } from "@podible/application/book-search";
import type { RankingStore } from "@podible/lifecycle/rankings";
import type { MediaType, ReleaseRow } from "../../app-types";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import type { AcquisitionParts } from "../../db/lifecycle/parts";
import type { RegistrationCache } from "../../db/registration-cache";
import type { BookAssets } from "../../library/book-assets";
import type { BookCatalog } from "../../library/book-catalog";
import type { BookReleases } from "../../library/book-releases";
import { selectSearchCandidates, selectManualImportPaths } from "../../library/agents";
import { audioEditionSchema, audioEditionPart, finalizeAudioEdition, markAudioEditionNoMatch, requireAudioEditionRequest } from "../../library/audio-editions";
import { reconcileBookView } from "../../library/book-storage";
import { inspectImportPath, prepareBookImport, importReleaseFromPath } from "../../library/importer";
import { assessBookUpgrade, reviewBookCandidate } from "../../library/quality-agent";
import { bookAutomaticUpgradeAllowed, bookManualSelectionKey, currentBookQualityBaseline, finalizeBookUpgrade,
  pendingBookReview, stageBookUpgrade, stageBookRepair, validateBookRepair } from "../../library/quality-state";
import { planSnatchGroup, retainBookSelectionIntent, retainManualChoice, runSearchBatch } from "../../library/service";
import { selection } from "../../media/book-ranking";
import { readBookSelection } from "../../media/book-selection";
import { bookDownloadClient, bookTransfer, bookMember, prepareBookDownload, type BookTorrentsRepo } from "../../media/book-torrents";
import { planIndexerQuery } from "../../media/indexer-query-plan";
import { recordIndexerTraffic } from "../../media/indexer-traffic";
import { managedBookTransmission } from "../../media/managed-transmission";
import type { ReleaseHealthRepo } from "../../media/release-health";
import type { ReleaseInboxRepo } from "../../media/release-inbox";
import { approvedCopies } from "../../media/reuse-dispatch";
import { getOrFetchCachedTorrentBytes } from "../../media/torrent-cache";
import type { TorrentClient } from "../../media/torrent-client";
import type { TrackerAnnounceState } from "../../media/tracker-announce-state";
import type { DownloadDescriptor } from "../../media/transfer-manager";
import type { TorrentRecordsRepo } from "../../db/torrent-records";
import { pendingEditions, type bookInputs, type AcquirePayload } from "../acquire";
import { bookDemand, requestedForJob } from "../book-demand";
import { bookFacts, bookImport } from "../book-operation";
import { bookCheckpoint, observeBook, restoreBookPlan, type ProgressTask } from "../book-progress";
import { rejectImport, recoveryRequest } from "../book-recovery";
import { bookRegistration, pendingBookRegistration, bookSettlement } from "../book-registration";
import { bind, methods, provider, writes, type Turn } from "../binding";
import { registerGroup } from "../download-plan";
import { importRelease, type ImportTask, type ImportJobPayload } from "../imports";
import { reconcileRegistration } from "../settle-add";

type Sources = Pick<JobStore,"getJob"|"createJob"|"markJobCancelled"|"recordTransferRejection"|
  "assertBookReservation"|"requiresRequest"|"candidateHistory"|"latestDiscovery"|"discoveryDecision"|
  "saveDiscoveryDecision"|"authorizeBookSource"|"admit"|"retryJob"|"authorizeDownload"|"listReleaseDownloadJobs"|"jobAuthority">
  & Pick<SettingsStore,"getJsonState"|"setJsonState"> & Parameters<typeof requestedForJob>[0]
  & Parameters<typeof bookDemand>[0] & Omit<Parameters<typeof approvedCopies>[0],"bookReleases"> & Parameters<typeof registerGroup>[0] & {
    catalog:Pick<BookCatalog,"getBook"|"getBookRow"|"listAllBooks"|"updateBookMetadata">;
    assets:Pick<BookAssets,"editions"|"getManifestation"|"listManifestationsByBook"|"getAssetFiles"|"findAssetByProducer"|
      "producerForAsset"|"editionPublisher"|"listAssetsByManifestation"|"listAssetsByBook"|"reviews"|"ensureManifestation"|
      "stageSelection"|"settleSelection"|"isManifestationBlocked"|"setManifestationPreference"|"pruneEmptyManifestationIfUnreferenced"|
      "addAsset"|"addManifestation"|"promoteLocal">;
    bookReleases:Pick<BookReleases,"get"|"importReopened"|"setStatus"|"forBook"|"byInfoHash"|"create"|"forHash"|"byProviderGuid">;
    bookTorrents:Pick<BookTorrentsRepo,"get"|"attach"|"layout"|"members"|"reserve"|"reclaimOrphan">;
    acquisitionParts:Pick<AcquisitionParts,"get"|"source"|"requireDestination"|"destination"|"requestedParts"|"localOutput"|
      "proof"|"transferReceipt"|"match"|"place"|"start"|"assignSource">;
    transfers:Pick<TorrentRecordsRepo,"observe">;
    reuseTorrent:Parameters<typeof prepareBookDownload>[0]["reuseTorrent"];
    registrationCache:RegistrationCache<DownloadDescriptor["metadata"]>;
    releaseHealth:Pick<ReleaseHealthRepo,"isOfferBlocked"|"assertEligible">;
    releaseInbox:Pick<ReleaseInboxRepo,"entries"|"recordPick">;
    trackerAnnounces:Pick<TrackerAnnounceState,"currentMetainfo">;
    rankings:Pick<RankingStore,"read"|"save">;
};
type Providers = {
  getSettings():AppSettings;
  onLog?(message:string):void;
  modelProvider?:ModelProvider;
  downloadNetworkAvailable?():Promise<boolean>;
  bookTorrentClient?:TorrentClient;
};
type BookTurn = Turn<"acquire"|"import">;
type Acquire = Parameters<typeof bookInputs>[0];
type Slot = {bookId:number;media:MediaType};

function releaseFor(source:Sources,{bookId,media}:Slot,id:number) {
  const row = source.bookReleases.get(id);
  if (!row || row.book_id !== bookId || row.media_type !== media)
    throw Error("Book release belongs to another request");
  return row;
}

function approve(source:Sources,turn:BookTurn,slot:Slot) {
  const writer = {
    operations:methods(source.operations,"enqueue"),
    bookReleases:methods(source.bookReleases,"get"),
    selections:methods(source.selections,"remember"),
  };
  return (releaseId:number) => {
    const id = turn.transaction(()=>{
      releaseFor(source,slot,releaseId);
      return approvedCopies(writer,{scope:{media:slot.media,targetId:slot.bookId},acquisitionId:releaseId}).id;
    });
    turn.copyReady(id);
  };
}

function manual(source:Sources,slot:Slot) {
  const key = bookManualSelectionKey(slot.bookId,slot.media);
  return {
    getJsonState<T>(requested:string) {
      if (requested !== key) throw Error("Manual choice belongs to another book");
      return source.getJsonState<T>(key);
    },
  };
}

function writerProof(source:Sources,slot:Slot) {
  return {
    getJob(id:number) {
      const job = source.getJob(id);
      return job && job.book_id === slot.bookId ? job : null;
    },
    bookReleases:methods(source.bookReleases,"get"),
    acquisitionParts:methods(source.acquisitionParts,"destination","source","localOutput","proof"),
    assets:methods(source.assets,"getAssetFiles","listAssetsByManifestation","producerForAsset","editionPublisher","editions"),
  };
}

function reviewIntent(source:Sources,turn:BookTurn,slot:Slot) {
  return {
    ...manual(source,slot),transaction:turn.transaction,
    ...methods(source,"getJob"),
    bookTorrents:methods(source.bookTorrents,"get"),
    bookReleases:methods(source.bookReleases,"get"),
    assets:{
      ...methods(source.assets,"getManifestation","editions","listAssetsByManifestation","getAssetFiles"),
      ...writes(turn,source.assets,"setManifestationPreference"),
      reviews:{...methods(source.assets.reviews,"get"),...writes(turn,source.assets.reviews,"stage")},
    },
  };
}

function candidates(source:Sources,slot:Slot,selected?:AcquirePayload["publicationOnly"]) {
  const proof = writerProof(source,slot);
  return pendingEditions({
    ...proof,...manual(source,slot),...methods(source,"requiresRequest"),
    assets:{...proof.assets,...methods(source.assets,"listManifestationsByBook"),reviews:methods(source.assets.reviews,"get")},
  },slot.bookId,slot.media,selected);
}

function finish(source:Sources,turn:BookTurn,providers:Providers,slot:Slot,selected?:number):NonNullable<ImportTask["finish"]> {
  const proof = writerProof(source,slot);
  const publication:Parameters<typeof finalizeBookUpgrade>[0] = {
    ...proof,...manual(source,slot),transaction:turn.transaction,
    catalog:methods(source.catalog,"getBookRow"),
    assets:{
      ...proof.assets,...methods(source.assets,"getManifestation","isManifestationBlocked"),
      ...writes(turn,source.assets,"stageSelection","settleSelection"),
      reviews:{...methods(source.assets.reviews,"get"),...writes(turn,source.assets.reviews,"finish")},
    },
  };
  const assess:Parameters<typeof finalizeBookUpgrade>[1] = provider(turn,(book,evidence)=>
    reviewBookCandidate(providers.getSettings(),providers.modelProvider,book,evidence));
  return provider(turn,async (id,wanted)=>{
    const edition = source.assets.getManifestation(id);
    if (!edition || edition.book_id !== slot.bookId || edition.kind !== slot.media ||
        (selected !== undefined && selected !== id)) throw Error("Book publication belongs to another request");
    return finalizeBookUpgrade(publication,assess,id,turn.active,wanted);
  });
}

function audio(source:Sources,turn:BookTurn,slot:Slot,request:number) {
  const proof = writerProof(source,slot);
  const publication:Parameters<typeof finalizeAudioEdition>[0] = {
    ...proof,transaction:turn.transaction,...methods(source,"latestDiscovery","discoveryDecision"),
    ...writes(turn,source,"saveDiscoveryDecision"),
    acquisitionParts:{...proof.acquisitionParts,...methods(source.acquisitionParts,"requestedParts")},
    assets:{
      ...proof.assets,...methods(source.assets,"getManifestation","isManifestationBlocked"),
      ...writes(turn,source.assets,"stageSelection","settleSelection"),
    },
  };
  return {
    audioPart:(id:number|null,index:number|null)=>audioEditionPart(publication,request,id,index),
    finishAudio:provider(turn,(id:number,wanted?:()=>void)=>finalizeAudioEdition(publication,request,id,()=>{
      turn.active();
      wanted?.();
    })),
  };
}

function importFiles(source:Sources,turn:BookTurn,providers:Providers,slot:Slot,options:ImportJobPayload):ImportTask {
  const {job,transaction,active} = turn;
  const {bookId,media} = slot;
  const {libraryRoot,agents} = providers.getSettings();
  const request = options.audioEditionRequestId;
  const roots = new Map<number,string>();
  if (job.release_id && options.basePath) roots.set(job.release_id,options.basePath);
  const local = !!options.localKey;
  const assigned = (releaseId:number) => {
    if (job.type === "import" ? job.release_id !== releaseId : !source.acquisitionParts.source(job,releaseId))
      throw Error("Unassigned book release");
    return releaseFor(source,slot,releaseId);
  };
  const catalog = { getBookRow(id:number) {
    if (id !== bookId) throw Error("Import target changed");
    return source.catalog.getBookRow(id);
  }};
  const view = {
    catalog:methods(source.catalog,"listAllBooks"),assets:methods(source.assets,"listAssetsByBook","getAssetFiles"),
  };
  const publish:Parameters<typeof importReleaseFromPath>[0] = {
    transaction,catalog,bookReleases:{get:assigned},
    assets:{
      ...methods(source.assets,"getAssetFiles"),
      ...writes(turn,source.assets,"addAsset","addManifestation","promoteLocal"),
    },
    publishedAsset:input=>source.assets.findAssetByProducer(job.id,input.producerPart),
    updateMetadata:change=>transaction(()=>{source.catalog.updateBookMetadata(bookId,change);}),
    imported:id=>transaction(()=>{assigned(id);source.bookReleases.setStatus(id,"imported");}),
    approveCopies:approve(source,turn,slot),
    reconcileView:provider(turn,async asset=>{await reconcileBookView(view,libraryRoot,active,asset);}),
  };
  return {
    active,log:message=>providers.onLog?.(message),
    asset(part) {
      const row = source.assets.findAssetByProducer(job.id,part);
      return row && {id:row.id,manifestation_id:row.manifestation_id};
    },
    imported:id=>assigned(id).status==="imported",
    ...(request !== undefined ? audio(source,turn,slot,request) : {
      finish:finish(source,turn,providers,slot,options.manifestationId ?? undefined),
    }),
    ...(job.type === "acquire" ? {
      blocked:(hash:string)=>source.releaseHealth.isOfferBlocked({key:"",infoHash:hash}),
      ...(!request && !options.repairReviewJobId && {
        upgrade(candidate,release,part,reference) {
          return transaction(()=>{
            const {operationKey,input,baseline,preflight} = candidate;
            const grant = source.acquisitionParts.source(job,release);
            if (grant?.part !== part || grant.approval?.reference !== reference ||
                !isDeepStrictEqual(grant.approval.candidate,candidate) || input.bookId !== bookId || input.kind !== media)
              throw Error("Mismatched book candidate");
            const {id} = source.assets.ensureManifestation(operationKey,input);
            source.acquisitionParts.place(job,release,part,id,reference);
            stageBookUpgrade(reviewIntent(source,turn,slot),{bookId,media,candidateId:id,parts:1,baseline,preflight});
            return id;
          });
        },
      }),
    } : {
      canResumeFailed(release:number) {
        const current = source.getJob(job.id);
        return current?.type === job.type && current.release_id === release &&
          (current.status === "queued" || current.status === "running") &&
          source.bookReleases.importReopened(release,job.id);
      },
      ...(options.userReportedIssue ? {
        repair(note,inspected) {
          return transaction(()=>{
            const {id} = source.assets.ensureManifestation("book-repair:"+job.id,
              {bookId,kind:media,preferredScore:PENDING_EDITION_SCORE,selectionNote:note});
            stageBookRepair(reviewIntent(source,turn,slot),{bookId,media,candidateId:id,parts:1,reviewJobId:job.id},inspected);
            return id;
          });
        },
      } : {assertEligible:(hash:string)=>source.releaseHealth.assertEligible("",hash)}),
    }),
    ...(local ? {
      selectionCurrent:()=>source.getJob(job.id)?.payload_json === job.payload_json,
      repairView:()=>transaction(()=>{ source.createJob({
        type:"reconcile",payload:{bookViewOnly:true},idempotencyKey:"manual:"+job.release_id+":repair-view",
      }); }),
    } : {
      clientId:(hash:string)=>source.bookTorrents.get(hash)?.client_id ?? null,
      download:provider(turn,async (release,hash,wanted,sealed)=>{
        if (assigned(release).info_hash !== hash) throw Error("Book transfer changed");
        const result = await bookDownloadClient({
          bookReleases:methods(source.bookReleases,"get"),
          bookTorrents:methods(source.bookTorrents,"get","members"),
          releaseHealth:methods(source.releaseHealth,"assertEligible"),
        },providers.bookTorrentClient,release).getImportSource(hash,()=>{active();wanted?.();},sealed);
        roots.set(release,result.basePath);
        return result;
      }),
      freshReview:!providers.modelProvider && !!agents.apiKey.trim(),
      review:{
        inspect:provider(turn,basePath=>{
          if (![...roots.values()].includes(basePath)) throw Error("Book review changed source");
          return inspectImportPath(basePath,libraryRoot);
        }),
        book() {
          const row = catalog.getBookRow(bookId);
          return row && {id:bookId,title:row.title,author:row.author};
        },
        select:provider(turn,(input,fresh)=>selectManualImportPaths(providers.getSettings(),input,{
          modelProvider:providers.modelProvider, freshImportDecisions:fresh ? fetch : undefined,
        })),
      },
    }),
    prepare:provider(turn,async (expected,path,options)=>{
      // Observation can advance snatched to downloading. Keep the original status for failed-release replay.
      const release = {...assigned(expected.id),status:expected.status};
      if (path !== null && path !== roots.get(release.id)) throw Error("Book import changed source");
      if (!isDeepStrictEqual(importRelease(release),expected) || options.producerJobId !== job.id ||
          (job.type === "acquire" && source.acquisitionParts.source(job,release.id)?.part !== options.producerPart))
        throw Error("Book import changed writer or source");
      const prepared = path ? await prepareBookImport({catalog},release,path,libraryRoot,options) : null;
      return provider(turn,async ()=>{
        const result = await importReleaseFromPath(publish,release,prepared,libraryRoot,options);
        return result.assetId;
      });
    }),
  };
}

function recovery(source:Sources,turn:Turn<"import">,slot:Slot,release:ReleaseRow,payload:ImportJobPayload):
  Parameters<typeof bookImport>[0]["rejection"] {
  const {job,transaction} = turn;
  const fixed = payload.localKey || payload.audioEditionRequestId !== undefined;
  const directed = payload.userReportedIssue || payload.repairReviewJobId !== undefined;
  return {
    transaction,
    ...(!fixed && !directed && {demand:{
      automatic:()=>bookAutomaticUpgradeAllowed(manual(source,slot),slot.bookId,slot.media),
      requested:()=>requestedForJob(methods(source,"reservationWanted","manuallyJoined"),job.id,slot.bookId,slot.media),
    }}),
    reject:(failure,action)=>transaction(()=>rejectImport({
      ...methods(source,"getJob","recordTransferRejection"),
      bookReleases:methods(source.bookReleases,"get","setStatus"),
      assets:methods(source.assets,"findAssetByProducer"),
    },job,release,failure,action)),
    ...(!fixed && {reacquire:(reason?:string)=>transaction(()=>{
      source.createJob(recoveryRequest(job,turn.generation,release,payload,reason));
    })}),
    cancel:()=>transaction(()=>{source.markJobCancelled(job.id);}),
  };
}

function pending(source:Sources,turn:Turn<"acquire">,providers:Providers,slot:Slot,
  plan:Parameters<typeof pendingBookRegistration>[4],reason:Parameters<typeof pendingBookRegistration>[5]) {
  const pin = plan.adding;
  if (!pin) throw Error("Missing pending registration");
  return pendingBookRegistration({
    active:turn.active,
    client(root) {
      const client = providers.bookTorrentClient ?? managedBookTransmission(root);
      return {
        id:client.id,
        inspect:provider(turn,(ref,files)=>{
          if (ref.clientId !== pin.clientId || ref.nativeId !== pin.cache.infoHash) throw Error("Book registration changed");
          return client.inspect({clientId:pin.clientId,nativeId:pin.cache.infoHash},files);
        }),
      };
    },
    registrationCache:methods(source.registrationCache,"pinned"),
    bookReleases:{...methods(source.bookReleases,"byInfoHash"),...writes(turn,source.bookReleases,"create")},
    bookTorrents:{...methods(source.bookTorrents,"get","layout"),...writes(turn,source.bookTorrents,"attach")},
    ...methods(source,"reuseTorrent"),
  },turn.job.id,slot.bookId,slot.media,plan,reason);
}

function cache(source:Sources,turn:BookTurn) {
  const store = source.registrationCache;
  return {
    ...methods(source,"getJsonState"),...writes(turn,source,"setJsonState"),transaction:turn.transaction,
    registrationCache:{
      namespace:store.namespace,
      ...methods(store,"get","blockedUntil"),...writes(turn,store,"defer","put"),
    },
  };
}

function search(source:Sources,turn:Turn<"acquire">,providers:Providers,slot:Slot,
  payload:AcquirePayload):NonNullable<Acquire["search"]> {
  const {bookId,media} = slot;
  const {modelProvider} = providers;
  const traffic = {transaction:turn.transaction,...methods(source,"getJsonState","setJsonState")};
  const settings = providers.getSettings();
  return {
    assertOperationActive:turn.active,
    deferProvider:ms=>turn.waits.deferProvider(ms),
    onLog:message=>providers.onLog?.(message),
    releaseInbox:{
      entries(ids) {
        if (ids.some(id=>!payload.feedCandidateIds?.includes(id))) throw Error("Unknown book inbox offer");
        return source.releaseInbox.entries(ids);
      },
    },
    search:provider(turn,async query=>{
      const config = providers.getSettings();
      const book = source.catalog.getBookRow(bookId);
      const plan = await planIndexerQuery(config,{media,query,title:book?.title,author:book?.author},modelProvider);
      turn.active();
      return runSearchBatch(config,{query:plan.primaryQuery,media},{
        alternateQuery:plan.alternateQuery,
        onRequest:()=>recordIndexerTraffic(traffic,"acquisition","search_text"),
      });
    }),
    select:provider(turn,async (input,subject,fresh)=>{
      if (input.book?.id !== bookId || input.media !== media) throw Error("Search changed book");
      return selectSearchCandidates(settings,input,{
        subject,modelProvider,preferSearchAgent:!!modelProvider || !!settings.agents.apiKey.trim(),
        repo:{...cache(source,turn),bookReleases:methods(source.bookReleases,"forBook"),
          assets:methods(source.assets,"listManifestationsByBook")},
        freshAcquisitionDecisions:fresh ? {fetch,minConfidence:0.95,minMargin:0.5} : undefined,
      });
    }),
  };
}

function registration(source:Sources,turn:Turn<"acquire">,providers:Providers,slot:Slot):Acquire["register"] {
  const {job,active,transaction} = turn;
  const {bookId,media} = slot;
  const {libraryRoot} = providers.getSettings();
  const proof = writerProof(source,slot);
  const review = reviewIntent(source,turn,slot);
  const intent = {transaction,...methods(source,"getJsonState","setJsonState")};
  const snatch:Parameters<typeof planSnatchGroup>[0] = {
    transaction,...manual(source,slot),
    ...methods(source,"listReleaseDownloadJobs","jobAuthority","discoveryDecision"),
    ...writes(turn,source,"saveDiscoveryDecision"),
    getJob:proof.getJob,
    catalog:methods(source.catalog,"getBookRow"),
    bookTorrents:{...methods(source.bookTorrents,"get"),...writes(turn,source.bookTorrents,"attach")},
    bookReleases:{
      ...methods(source.bookReleases,"get","byProviderGuid","forHash","forBook","byInfoHash"),
      ...writes(turn,source.bookReleases,"create","setStatus"),
    },
    releaseHealth:methods(source.releaseHealth,"assertEligible"),
    assets:{
      ...proof.assets,...review.assets,...methods(source.assets,"listAssetsByBook","isManifestationBlocked"),
      ...writes(turn,source.assets,"ensureManifestation","pruneEmptyManifestationIfUnreferenced"),
    },
    acquisitionParts:{
      ...proof.acquisitionParts,...methods(source.acquisitionParts,"get","match","requestedParts","transferReceipt"),
      ...writes(turn,source.acquisitionParts,"start","assignSource"),
    },
    selections:writes(turn,source.selections,"remember"),
    approveCopies:approve(source,turn,slot),
    authorizeDownload:(writer,id)=>transaction(()=>{releaseFor(source,slot,id);source.authorizeDownload(writer,id);}),
    authorizeBookSource:(writer,id)=>transaction(()=>{
      if (writer.id !== job.id) throw Error("Book writer changed");
      releaseFor(source,slot,id);
      source.authorizeBookSource(job,id);
    }),
    retryWriter:(writer,id)=>transaction(()=>{
      if (proof.getJob(writer)?.type !== "acquire" || !source.listReleaseDownloadJobs(id).some(row=>row.id===writer))
        throw Error("Book writer changed");
      return source.retryJob(writer).id;
    }),
    publishEdition:(edition,release)=>transaction(()=>{
      releaseFor(source,slot,release);
      const next = source.admit({kind:"book",bookId,formats:[media],commandId:"book:publish:"+edition,
        publication:{edition,release}}).primary!;
      return source.retryJob(next.acquisition.jobId).id;
    }),
    retainManualChoice:(id,title,joined)=>transaction(()=>retainManualChoice(intent,bookId,media,id,title,joined)),
    retainIntent:(hash,evidence)=>retainBookSelectionIntent(intent,{bookId,mediaType:media},hash,evidence),
    recordPick:(id,reason)=>transaction(()=>{source.releaseInbox.recordPick(id,media,bookId,reason);}),
  };
  const download:Parameters<typeof prepareBookDownload>[0] = {
    bookTorrents:{...methods(source.bookTorrents,"get","layout"),...writes(turn,source.bookTorrents,"reserve","reclaimOrphan")},
    ...methods(source,"reuseTorrent"),
    catalog:methods(source.catalog,"getBookRow"),bookReleases:methods(source.bookReleases,"forHash"),
    releaseHealth:methods(source.releaseHealth,"assertEligible","isOfferBlocked"),
  };
  const downloads:Parameters<typeof planSnatchGroup>[1] = {
    descriptor:provider(turn,(part,{onLog,revalidate})=>getOrFetchCachedTorrentBytes(cache(source,turn),part,{onLog,revalidate})),
    prepare:provider(turn,(descriptor,options,tracker,commit)=>prepareBookDownload(download,{libraryRoot},bookId,descriptor,{
      ...options,bookTorrentClient:providers.bookTorrentClient,assertActive:active,
      currentMetainfo:()=>source.trackerAnnounces.currentMetainfo(tracker,descriptor.bytes),
    },commit,media)),
  };
  const journal = {transaction,registrations:methods(source.registrations,"admit","release","assertWritable","settleAdd")};
  return provider(turn,async (request,options,progress,baseline)=>{
    if (request.bookId !== bookId || request.mediaType !== media || progress.media !== media)
      throw Error("Book registration changed request");
    const registration = bookRegistration({
      transaction,bookReleases:methods(source.bookReleases,"get"),bookTorrents:methods(source.bookTorrents,"get"),
      registrationCache:{...methods(source.registrationCache,"pinned"),...writes(turn,source.registrationCache,"registration")},
    },job.id,progress,baseline);
    const group = await planSnatchGroup(snatch,downloads,request,{...options,assertActive:active,registration});
    active();
    return registerGroup(journal,group);
  });
}

function progress(source:Sources,turn:Turn<"acquire">,providers:Providers,slot:Slot,initial:ReturnType<typeof bookCheckpoint>) {
  const {job,transaction,active,journal} = turn;
  const {bookId,media} = slot;
  const acquisitionId = "discovery:"+job.id;
  const bindings = {bookTorrents:methods(source.bookTorrents,"get"),bookReleases:methods(source.bookReleases,"get")};
  const records = {...bindings,releaseHealth:methods(source.releaseHealth,"assertEligible")};
  const reads = {
    active,
    release:(id:number)=>importRelease(releaseFor(source,slot,id)),
    transaction,
    imported:(part:number)=>!!source.assets.findAssetByProducer(job.id,part),
    grant(id:number) {
      const grant = source.acquisitionParts.source(job,id);
      if (!grant) return null;
      const {part,infoHash,manifestationId,sequenceInManifestation,approval,audioEditionRequestId,repairReviewJobId,
        userReportedIssue,preferAgentFirst} = grant;
      return {part,infoHash,manifestationId,sequenceInManifestation,approval,audioEditionRequestId,repairReviewJobId,
        userReportedIssue,preferAgentFirst};
    },
    transfer(release:Pick<ReleaseRow,"info_hash"|"id">) {
      const grant = source.acquisitionParts.source(job,release.id);
      if (!grant || grant.infoHash !== release.info_hash) throw Error("Book transfer changed");
      return bookTransfer(bindings,release);
    },
  };
  const rankings:ProgressTask["rankings"] = {
    read(id) {
      const value = source.rankings.read(id);
      if (!value || typeof value !== "object" || !("acquisitionId" in value) || value.acquisitionId !== acquisitionId)
        throw Error("Mismatched selection checkpoint");
      return value;
    },
    save(value) {
      if (value.acquisitionId !== acquisitionId) throw Error("Ranking belongs to another acquisition");
      return transaction(()=>source.rankings.save(value));
    },
  };
  let latest = selection.parse(initial);
  function save(kind:"selection"|"registration"|"attached"|"inspected",value:unknown) {
    const receipt = selection.parse(value);
    if (receipt.book !== bookId || (kind==="registration") !== !!receipt.selection?.adding)
      throw Error("Book registration checkpoint changed");
    journal[kind](receipt);
    latest = receipt;
  }
  const task:ProgressTask = {
    ...reads,rankings,
    transfer(release) {
      const {binding,ref} = reads.transfer(release);
      const {book_id,releaseIds,client_id,root_id,root_path,root_token,relative_path,registrationId,transferId} = binding;
      return {ref,binding:{book_id,releaseIds,client_id,root_id,root_path,root_token,relative_path,registrationId,transferId}};
    },
    wanted:()=>requestedForJob(methods(source,"reservationWanted","manuallyJoined"),job.id,bookId,media),
    journal:{
      validateSubscription:members=>journal.validateSubscription(members),
      registration:state=>save("registration",state),
      selection:state=>save("selection",state),
      attached:state=>save("attached",state),
    },
    observe:(pin,wanted,replace,state)=>observeBook({
      ...reads,
      member(binding,current) {
        if (binding.book_id !== bookId || !pin.parts.some(part=>part.registration===binding.registrationId))
          throw Error("Book transfer changed");
        return bookMember(records,binding,current,
          row=>transaction(()=>{current();source.transfers.observe(binding.registrationId,row);}),providers.bookTorrentClient);
      },
      blocked:hash=>source.releaseHealth.isOfferBlocked({key:"",infoHash:hash}),
      online:providers.downloadNetworkAvailable && provider(turn,()=>providers.downloadNetworkAvailable!()),
    },{id:job.id,book_id:bookId,media},pin,wanted,replace,
      members=>turn.waits.group(members,z.json().parse(state)),()=>save("inspected",state)),
  };
  const settle:Acquire["settle"] = async (plan,reason,acknowledge)=>{
    if (!latest.selection?.adding || !isDeepStrictEqual(restoreBookPlan(rankings,job,media,latest.selection),plan))
      throw Error("Book registration checkpoint changed");
    const {dependencies,input} = pending(source,turn,providers,slot,plan,reason);
    await reconcileRegistration({
      transaction,registrations:methods(source.registrations,"admit","release","assertWritable","settleAdd"),
    },{...bookSettlement(dependencies,input),acknowledge});
  };
  return {progress:task,settle};
}

const acquisition = bookSearchOptions.extend({
  fixedSelection:z.string().optional(),
  publicationOnly:z.strictObject({edition:z.int().positive(),release:z.int().positive()}).optional(),
  bookId:z.int().positive(),media:z.array(z.enum(["audio","ebook"])).optional(),
  feedCandidateIds:z.array(z.int().positive()).optional(),feedRoutingNote:z.string().optional(),
  considerUpgrade:z.boolean().optional(),repairReviewJobId:z.int().positive().optional(),
  audioEdition:audioEditionSchema.optional(),
});

function acquire(source:Sources,providers:Providers,turn:Turn<"acquire">):
  {dependencies:Parameters<typeof bookFacts>[0];input:Parameters<typeof bookFacts>[1]} {
  const {job,journal,active} = turn;
  const state = bookCheckpoint(job,journal.cursor.state_json);
  const settling = turn.stage === "settle-add";
  const media = source.assertBookReservation(job,settling);
  const bookId = state.book;
  const raw = JSON.parse(job.payload_json!);
  if (settling) {
    if (!media || !state.selection?.adding) throw Error("Missing pending registration");
    const plan = restoreBookPlan(methods(source.rankings,"read"),job,media,state.selection);
    return pending(source,turn,providers,{bookId,media},plan,
      raw.repairReviewJobId ? "recovery" : state.selection.approved?.assessment ? "upgrade" : "initial");
  }
  const {phase} = journal;
  if ((phase === "transfer" || phase === "inspection") && !state.attached) throw Error("Missing acquisition outputs");
  if ((phase === "registration") !== !!state.selection?.adding) throw Error("Book registration checkpoint changed");
  if (!media && !state.completed) throw Error("Missing book reservation");
  if (!media || state.completed) return {dependencies:{completed:true},input:null};

  const slot = {bookId,media};
  const payload = acquisition.parse(raw);
  const input = {id:job.id,book_id:bookId,media,payload};
  const selected = payload.publicationOnly;
  if (selected) {
    if (state.selection || state.attached) throw Error("Cannot replace a pending acquisition");
    return {input,dependencies:{
      active,finish:finish(source,turn,providers,slot,selected.edition),
      selected:()=>candidates(source,slot,selected).next().value ?? undefined,
      pending:()=>!!pendingBookReview({assets:{reviews:methods(source.assets.reviews,"get")}},bookId,media,selected.edition),
    }};
  }
  const fixed = payload.fixedSelection;
  const request = payload.audioEdition;
  const repair = payload.repairReviewJobId;
  const requiresDemand = source.requiresRequest(job);
  const settings = providers.getSettings();
  const automatic = fixed===undefined && !request && !repair;
  const review = {assets:methods(source.assets,"editions","getAssetFiles","listAssetsByManifestation"),
    bookReleases:methods(source.bookReleases,"get")};
  return {input:{...input,phase,state},dependencies:{
    ...progress(source,turn,providers,slot,state),
    active,transaction:turn.transaction,requiresDemand,
    generation:turn.generation,customModel:!!providers.modelProvider,
    log:message=>providers.onLog?.(message),
    editionPreference:settings.agents.editionPreference,
    book() {
      const row = source.catalog.getBookRow(bookId);
      return row && {id:row.id,title:row.title,author:row.author,description:row.description};
    },
    ...(fixed !== undefined ? {
      fixed:()=>readBookSelection({rankings:methods(source.rankings,"read")},fixed,bookId,media),
    } : {search:search(source,turn,providers,slot,payload)}),
    ...(request && {
      audioRequest:()=>requireAudioEditionRequest(methods(source,"latestDiscovery","discoveryDecision"),job.id,bookId,request),
      ownedAudio() {
        const owned = source.bookReleases.forBook(bookId);
        return (hash,url)=>owned.some(row=>hash ? hash === row.info_hash : url === row.url);
      },
      noMatch:()=>turn.transaction(()=>markAudioEditionNoMatch(methods(source,"discoveryDecision","saveDiscoveryDecision"),job.id)),
    }),
    ...(payload.feedCandidateIds && {
      feedWanted() {
        const book = source.catalog.getBook(bookId);
        return !!book && !!bookDemand({
          ...manual(source,slot),catalog:methods(source.catalog,"claims"),retention:methods(source.retention,"suspended"),
        },book,media,!!payload.considerUpgrade && (!!providers.modelProvider || !!providers.getSettings().agents.apiKey.trim()));
      },
    }),
    ...(repair && {validateRepair:()=>{validateBookRepair({
      ...methods(source,"getJob"),bookReleases:methods(source.bookReleases,"get"),
    },bookId,media,repair);}}),
    ...(automatic && {
      automatic:()=>bookAutomaticUpgradeAllowed(manual(source,slot),bookId,media),
      baseline:()=>currentBookQualityBaseline(review,bookId,media),
      currentEditionHas(id,parts) {
        const edition = source.assets.getManifestation(id);
        if (!edition || edition.book_id !== bookId || edition.kind !== media) throw Error("Book edition changed");
        return source.assets.listAssetsByManifestation(id).some(asset=>{
          const row = asset.source_release_id !== null && source.bookReleases.get(asset.source_release_id);
          return row && row.book_id === bookId && parts.some(part=>
            part.infoHash?.toLowerCase() === row.info_hash.toLowerCase() || part.url === row.url);
        });
      },
      assess:provider(turn,(evidence:Parameters<typeof assessBookUpgrade>[1])=>assessBookUpgrade(settings,evidence,providers.modelProvider)),
    }),
    ...(!state.selection && requiresDemand && !directedSearch(payload) && !payload.feedCandidateIds &&
      !payload.considerUpgrade && !request && !repair && {pendingEditions:()=>candidates(source,slot)}),
    releaseHealth:methods(source.releaseHealth,"isOfferBlocked"),
    history:()=>source.candidateHistory(job.id,"discovery:"+job.id,media+":"+bookId),
    release(id) {
      const {book_id,media_type,info_hash,status} = releaseFor(source,slot,id);
      return {book_id,media_type,info_hash,status};
    },
    register:registration(source,turn,providers,slot),
    files:importFiles(source,turn,providers,slot,{audioEditionRequestId:request ? job.id : undefined,repairReviewJobId:repair}),
    failPart:(part,id,message)=>turn.transaction(()=>{
      if (source.acquisitionParts.source(job,id)?.part !== part) throw Error("Book transfer changed");
      if (source.assets.findAssetByProducer(job.id,part)) throw Error("Part already imported");
      source.bookReleases.setStatus(id,"failed",message);
    }),
  }};
}

const localSelection = z.object({
  basePath:z.string().nullish(),localKey:z.string().optional(),localProof:z.string().optional(),
  selectedPaths:z.array(z.string()).optional(),rejectedSourcePaths:z.array(z.string()).optional(),
});

export function bindings(source:Sources,providers:Providers) {
  return [
    bind("acquire",bookFacts,turn=>acquire(source,providers,turn)),
    bind("import",bookImport,turn=>{
      const {job} = turn;
      const release = job.release_id && source.bookReleases.get(job.release_id);
      if (!release || release.book_id !== job.book_id) throw Error("Missing book import source");
      const slot = {bookId:release.book_id,media:release.media_type};
      const {manifestationId,sequenceInManifestation,audioEditionRequestId,repairReviewJobId,userReportedIssue,preferAgentFirst} =
        source.acquisitionParts.requireDestination(job);
      const payload = {...localSelection.parse(JSON.parse(job.payload_json ?? "{}")),
        manifestationId,sequenceInManifestation,audioEditionRequestId,repairReviewJobId,userReportedIssue,preferAgentFirst};
      return {
        dependencies:{
          rejection:recovery(source,turn,slot,release,payload),
          files:importFiles(source,turn,providers,slot,payload),
        },
        input:{id:job.id,release:importRelease(release),payload},
      };
    }),
  ] as const;
}
