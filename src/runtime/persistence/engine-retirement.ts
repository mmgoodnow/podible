import type { Database } from "bun:sqlite";
import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import type { displacement } from "@podible/lifecycle/retirement";
import { fingerprint } from "@podible/lifecycle/rankings";
import { observedTransfer, playbackRecord } from "../../db/lifecycle/playback-record";
import { registrationRetirement } from "../../media/registration-sweep";
import { TorrentRecordsRepo } from "../../db/torrent-records";
import { retirementDigest } from "../../media/torrent-retirement-evidence";
import { completeDaemonRecord, type RetirementDaemon, type RetirementDaemonSnapshot } from "../../media/torrent-retirement-transmission";
import type { RetirementBinding, TorrentRetirementAdapters } from "../../media/torrent-retirement-types";
import { stewardshipBindingFromSettings } from "../../media/stewardship-binding";
import { inspectCanonicalTv, verifyPackAnchor, verifyPackCandidate, verifyTvPackRetirement } from "../../tv/retirement-proof";
import { settings } from "./accounts";
import type { bookTorrents } from "./books";
import { assertOrderedSelection, orderedDestination } from "./engine-ordered-output";
import { bookDestination } from "./engine-book-output";
import { fileIdentity, readActive } from "./engine-request";
import { videoDestination } from "./engine-video-output";

type Pair = NonNullable<ReturnType<typeof displacement>>;
type Origin = Pair["current"];
type Source = Origin["sources"][number];
type Ports = Pick<TorrentRetirementAdapters,"movieLibrary"|"packLibrary">;

type Receipt = ReturnType<typeof playbackRecord>["inspections"][number];

// Publication adapters identify their ordered objects and revalidate their
// own storage. External publishers also verify that the selected view plays.
type Destination = {
  paths:readonly (readonly string[])[];
  digest:string;
  storage():Promise<string|void>;
  validate():void;
  verify?():Promise<void>;
};

const managed = (source:Source) => source.transferId==="torrent:"+source.clientId+":"+source.infoHash;

// The client must still be seeding exactly what was inspected, including
// non-playable members. A matching publication alone never identifies it.
function registration(db:Database, source:Source, binding:RetirementBinding, {inspection,files}:Receipt) {
  const transfer=observedTransfer(db,source.acquisitionId,source.transferId);
  if (!transfer || !managed(source) || transfer.id!==source.transferId || transfer.authority!=="managed" ||
      transfer.state!=="seeding" || transfer.protection==="unverified" ||
      transfer.release!==inspection.input.release || inspection.expected?.revision!==source.infoHash ||
      transfer.placement.client!==binding.clientId || transfer.placement.root!==binding.root ||
      path.join(binding.root,transfer.placement.target)!==binding.directory || source.infoHash!==binding.hash ||
      !files.length || files.length>256 || transfer.members.length!==files.length ||
      transfer.members.some((member,i)=>!member.complete || member.index!==i) ||
      files.some(file=>!file.pathRef.startsWith(binding.directory+path.sep) || path.resolve(file.pathRef)!==file.pathRef))
    throw Error("No complete managed transfer inspection");
  const readOnly=transfer.protection==="read-only";
  function record(snapshot:RetirementDaemonSnapshot) {
    const row=completeDaemonRecord(binding,snapshot);
    if (row.labels.includes("Podible Seed Only")!==readOnly || row.files?.length!==files.length ||
        row.fileStats?.length!==files.length || row.totalSize!==files.reduce((n,file)=>n+file.bytes,0) ||
        files.some((file,index)=>{
          const actual=row.files?.[index];
          return actual?.name!==path.relative(binding.directory,file.pathRef) || actual.length!==file.bytes ||
            actual.bytesCompleted!==file.bytes || row.fileStats?.[index]?.wanted!==!readOnly;
        })) throw Error("Daemon membership changed");
    return row;
  }
  return {binding,record,digest:retirementDigest([binding.bindingDigest,transfer,files]),
    validate:()=>{ for (const file of files) fileIdentity(file); }};
}

// Read one sealed publication per item and the exact inspections contributing
// to it, even if a later writer appended to the same recording.
function publication(db:Database, config:AppSettings, origin:Origin, candidate:RetirementBinding, ports?:Ports) {
  const {versionId,publisher}=origin;
  if (!publisher) throw Error("Unverified publication owner");
  const inspected=new Map<string,Receipt>();
  const items=origin.items.map(({item,active,publisher:writer})=>{
    const {version,publication,proof,inspections}=playbackRecord(db,{active:versionId,publisher,item});
    const selected=active===versionId;
    if (selected && writer!==publisher) throw Error("Changed publication owner");
    for (const {inspection,files} of inspections) {
      const id=inspection.transfer;
      if (!id || inspection.input.revision!==fingerprint(files) || inspection.bindings.length!==files.length || files.some((file,index)=>{
        const pin=inspection.bindings[index];
        return pin?.index!==index || pin.file!==file.id || pin.revision!==file.revision;
      }) || (inspected.has(id) && inspected.get(id)!.inspection.id!==inspection.id))
        throw Error("Conflicting publication inspection");
      inspected.set(id,{inspection,files});
    }
    const bindings=publication.bindings;
    const files=bindings.map(binding=>{
      const file=inspections.find(c=>c.files[binding.index]?.id===binding.file)?.files[binding.index];
      if (!file || file.revision!==binding.revision) throw Error("Missing publication member");
      return file;
    });
    if (candidate.registered && (candidate.registered.item!==item || version.id!==versionId))
      throw Error("Unregistered publication");
    return {item,selected,files,bindings,version:version.id,output:candidate.registered ? proof.outputs : proof.output,evidence:proof.evidence};
  });
  if (origin.sources.length!==inspected.size || origin.sources.some(s=>!inspected.has(s.transferId)))
    throw Error("Unaccounted publication source");
  const destination:Destination=candidate.registered ? orderedDestination(config.libraryRoot,items)
    : candidate.media==="books" ? bookDestination(config.libraryRoot,items)
    : videoDestination(db,config,candidate.media,versionId,items,ports);
  return { inspected, destination, digest:retirementDigest([origin,items,destination.digest]),
    validate() {
      destination.validate();
      for (const [i,{item,selected,files,bindings,version,evidence}] of items.entries()) {
        const identities=files.map((file,j)=>fileIdentity(file,destination.paths[i]![j]!));
        if (fingerprint([version,item,bindings,identities])!==evidence) throw Error("Changed publication files");
        if (selected && candidate.registered)
          assertOrderedSelection(db,item,version,publisher,files,items[i]!.output);
        else if (selected) {
          const current=readActive(db,item);
          if (!current || current==="unverified" || current.id!==version) throw Error("Unverified current publication");
        }
      }
    },
  };
}

// Only the proposed registration is needed from a superseded version. Its
// siblings may have retired already. Every replacement source must survive.
type Replacements = {current:Origin; ports:Ports; books:Pick<ReturnType<typeof bookTorrents>,"stewardship">};
function proof(db:Database, previous:Origin, binding:RetirementBinding, replacement?:Replacements) {
  const {current,ports}=replacement ?? {};
  const config=settings(db).readSettings();
  if (!config) throw Error("Unavailable publication settings");
  const before=publication(db,config,previous,binding);
  const source=registration(db,previous,binding,before.inspected.get(previous.transferId)!);
  const after=current && publication(db,config,current,binding,ports);
  const anchors=(current?.sources ?? []).map(origin=>{
    const row=binding.media==="books" ? replacement!.books.stewardship(origin.clientId,origin.infoHash)
      : new TorrentRecordsRepo(db).get(origin.clientId,origin.infoHash);
    const target=row && "transfer_id" in row && stewardshipBindingFromSettings(config,binding.media==="books" ? "books" : "screen",{...row},origin.clientId);
    if (!target || target.media!==binding.media || row.transfer_id!==origin.transferId || target.hash===binding.hash ||
        target.registered?.item!==binding.registered?.item || target.registered?.work!==binding.registered?.work)
      throw Error("Unknown replacement registration");
    return registration(db,origin,target,after!.inspected.get(origin.transferId)!);
  });
  const digest=retirementDigest([before.digest,source.digest,after?.digest,anchors.map(r=>r.digest)]);
  async function verifyAnchor(candidate:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void) {
    const ids=new Set([candidate.record!.id]);
    active();
    for (const anchor of anchors) {
      const fresh=await daemon.read(anchor.binding,true);
      active();
      const row=anchor.record(fresh);
      if (fresh.identityDigest!==candidate.identityDigest || fresh.sessionDigest!==candidate.sessionDigest || ids.has(row.id))
        throw Error("Replacement registration changed");
      ids.add(row.id);
    }
    const owners=[await before.destination.storage(),await after?.destination.storage()];
    active();
    source.validate();
    for (const anchor of anchors) anchor.validate();
    before.validate();
    after?.validate();
    return retirementDigest([digest,candidate.identityDigest,candidate.sessionDigest,[...ids],owners]);
  }
  return {digest,candidate:source.record,verifyAnchor,
    async verify(candidate:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void) {
      if (after?.destination.verify) {
        after.validate();
        active();
        await after.destination.verify();
      }
      return verifyAnchor(candidate,daemon,active);
    }};
}

type CanonicalStorage = Parameters<typeof inspectCanonicalTv>[0] & Parameters<typeof verifyTvPackRetirement>[0];

export function engineRetirement(db:Database, legacy:CanonicalStorage & {bookTorrents:Replacements["books"]}) {
  return (pair:Pair, binding:RetirementBinding, ports:Ports) => {
    const {previous,current}=pair;
    if (managed(previous) || managed(current)) return proof(db,previous,binding,{current,ports,books:legacy.bookTorrents});
    // The older sealed TV layout has its own storage proof. An incomplete
    // engine receipt may never fall back to that different authority.
    if (binding.media!=="tv" || previous.sources.length!==1 || current.sources.length!==1)
      throw Error("Unsupported historical storage layout");
    const pack=inspectCanonicalTv(legacy,pair,binding);
    return { digest:pack.digest,
      candidate:(snapshot:RetirementDaemonSnapshot)=>verifyPackCandidate(pack,snapshot),
      verify:(snapshot:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void)=>
        verifyTvPackRetirement(legacy,pack,snapshot,daemon,active,ports.packLibrary),
      verifyAnchor:(snapshot:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void)=>
        verifyPackAnchor(pack,snapshot,daemon,active)};
  };
}

export function withdrawnRegistration(db:Database) {
  const store=registrationRetirement(db);
  return (work:string,binding:RetirementBinding)=>{
    const origin=store.withdrawnOrigin(work,{clientId:binding.clientId,infoHash:binding.hash});
    if (!origin || !managed(origin)) throw Error("No attributable withdrawn source");
    return { ...proof(db,origin,binding),
      history:{versionId:origin.versionId,acquisitionId:origin.acquisitionId,withdrawnWork:work} };
  };
}
