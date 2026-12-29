import { registrationRetirement } from "../../db/lifecycle/registration-sweep";
import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import type { Transfer } from "@podible/engine/values/engine";
import type { displacement } from "@podible/lifecycle/retirement";
import { playbackRecord } from "../../db/lifecycle/playback-record";
import { TorrentRecordsRepo } from "../../db/torrent-records";
import { PlexMovieLibrary } from "../../media/plex-library";
import { retirementDigest } from "../../media/torrent-retirement-evidence";
import { completeDaemonRecord, type RetirementDaemon, type RetirementDaemonSnapshot } from "../../media/torrent-retirement-transmission";
import type { RetirementBinding, TorrentRetirementAdapters } from "../../media/torrent-retirement-types";
import { stewardshipBindingFromSettings } from "../../media/stewardship-binding";
import { assertVideoStorage } from "../../media/video-storage";
import { MovieRepo } from "../../movies/repo";
import { TvRepo } from "../../tv/repo";
import { packPlayback } from "../../tv/retirement-proof";
import { settings } from "./accounts";
import { fileIdentity, readActive } from "./engine-request";

type Pair = NonNullable<ReturnType<typeof displacement>>;
type Origin = Pair["current"];

// The engine's publication proof describes hardlinks into the managed
// object store. A historical view may be gone, but its inspected member,
// object identity and complete transfer manifest must still be provable.
function observed(db: Database, origin: Origin, binding: RetirementBinding) {
  const transfer = typedGet(db, sql<{value:string}>`SELECT c.value->'$.transfer' value
    FROM lifecycle_engine_events e JOIN json_each(e.decision,'$.changes') c
    WHERE e.acquisition_id=${origin.acquisitionId} AND c.value->>'$.kind'='record-transfer'
      AND c.value->>'$.transfer.id'=${origin.transferId} ORDER BY e.id DESC,c.key DESC LIMIT 1`);
  if (!transfer) throw Error("No proven transfer");
  const registered:Transfer = JSON.parse(transfer.value);
  if (registered.authority!=="managed" || registered.state!=="seeding" || registered.protection==="unverified" ||
      registered.placement.client!==binding.clientId || registered.placement.root!==binding.root ||
      path.join(binding.root,registered.placement.target)!==binding.directory || registered.members.length>256 ||
      registered.members.some((member,index)=>!member.complete || member.index!==index))
    throw Error("No complete managed transfer inspection");
  const evidence = origin.items.map(({item})=>{
    const {staged,changes,proof} = playbackRecord(db,{active:origin.versionId,publisher:origin.acquisitionId,item});
    const content = staged.version.content;
    const member = content.kind==="whole" && content.content.length===1 && content.content[0];
    const inspection = member && changes.find(c=>c.kind==="record-inspection" && c.inspection.id===member.inspection);
    if (!member || !inspection || inspection.kind!=="record-inspection" || inspection.inspection.transfer!==registered.id ||
        inspection.inspection.input.release!==registered.release || inspection.files.length!==registered.members.length ||
        inspection.inspection.bindings.length!==inspection.files.length || !inspection.files[member.index] ||
        inspection.files[member.index]!.id!==member.file || inspection.files[member.index]!.revision!==member.revision ||
        inspection.files.some((file,index)=>{
          const pin=inspection.inspection.bindings[index];
          return pin?.index!==index || pin.file!==file.id || pin.revision!==file.revision ||
            !file.pathRef.startsWith(binding.directory + path.sep) || path.resolve(file.pathRef)!==file.pathRef;
        })) throw Error("Incomplete publication inspection");
    const output:{object:string;link:string;serverPath:string;id:number}=proof.output;
    if (origin.versionId!==item.split(":")[0]+":"+output.id) throw Error("Wrong publication identity");
    return {item,output,index:member.index,files:inspection.files};
  });
  const files = evidence[0]!.files;
  if (evidence.some(row=>retirementDigest(row.files)!==retirementDigest(files))) throw Error("Conflicting inspections");
  const readOnly=registered.protection==="read-only";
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
  function validate(active:boolean) {
    for (const file of files) fileIdentity(file);
    for (const {item,output,index} of evidence) {
      const object=output.object;
      if (path.dirname(object)!==path.join(path.dirname(binding.root),"objects")) throw Error("Unmanaged video object");
      fileIdentity(files[index]!,object);
      if (active || origin.items.some(row=>row.item===item && row.active===origin.versionId)) {
        const current=readActive(db,item);
        if (!current || current==="unverified" || !lstatSync(output.link).isSymbolicLink() ||
            realpathSync(path.dirname(output.link))!==path.dirname(output.link) || realpathSync(output.link)!==object)
          throw Error("Replacement destination is no longer verified");
      }
    }
  }
  return {record,validate,evidence};
}

export function engineRetirement(db:Database) {
  return (pair:Pair, binding:RetirementBinding, ports:Pick<TorrentRetirementAdapters,"movieLibrary"|"packLibrary">) => {
    const {previous,current}=pair;
    const managed=(source:Origin)=>source.transferId==="torrent:"+source.clientId+":"+source.infoHash;
    if (!managed(previous) && !managed(current)) return null;
    if (!managed(previous) || !managed(current) || binding.media==="books" ||
        current.items.some(row=>row.publisher!==current.acquisitionId)) throw Error("Inconsistent registration origins");
    const config=settings(db).readSettings();
    const anchor=new TorrentRecordsRepo(db).get(current.clientId,current.infoHash);
    const target=anchor && stewardshipBindingFromSettings(config,"screen",{...anchor},current.clientId);
    if (!config || !target || target.media!==binding.media || anchor?.transfer_id!==current.transferId)
      throw Error("Unknown replacement registration");
    const before=observed(db,previous,binding), after=observed(db,current,target);
    const profile=config[binding.media], root=path.join(profile.managedRoot,"views","plex",binding.media);
    const plex={url:config.movies.plexUrl,token:config.movies.plexToken,sectionId:profile.plexSectionId};
    const outputs=after.evidence.map(({output})=>output);
    if (outputs.some(output=>!output.link.startsWith(root+path.sep) ||
        output.serverPath!==path.posix.join(profile.plexViewPath,path.relative(root,output.link))))
      throw Error("Plex destination changed");
    const work=typedGet(db,sql<{id:string}>`SELECT work_id id FROM lifecycle_items WHERE id=${current.items[0]!.item}`)!.id;
    const readOnly=()=>{ throw Error("Read-only playback verification"); };
    const movie=binding.media==="movies" && new MovieRepo(db,readOnly).movie(Number(work.split(":")[1]));
    const series=binding.media==="tv" && new TvRepo(db,readOnly).entry(Number(work.split(":")[1]));
    const episodes=after.evidence.map(({item,output})=>({serverPath:output.serverPath,
      episodes:series ? series.episodes.filter(ep=>ep.id===Number(item.split(":")[2])) : []}));
    const digest=retirementDigest([pair,target.bindingDigest,before.evidence,after.evidence,plex,work,movie,episodes]);
    const validate=()=>{ before.validate(false); after.validate(true); };
    async function verifyAnchor(candidate:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void) {
      active();
      const fresh=await daemon.read(target!,true);
      active();
      const row=after.record(fresh);
      if (fresh.identityDigest!==candidate.identityDigest || fresh.sessionDigest!==candidate.sessionDigest || row.id===candidate.record?.id)
        throw Error("Replacement registration changed");
      await assertVideoStorage(settings(db),path.join(profile.managedRoot,"objects"));
      active();
      validate();
      return retirementDigest([digest,fresh.identityDigest,fresh.sessionDigest,row.id]);
    }
    return {digest,candidate:before.record,verifyAnchor,
      async verify(candidate:RetirementDaemonSnapshot,daemon:RetirementDaemon,active:()=>void) {
        validate();
        active();
        const verified=movie ? await (ports.movieLibrary ?? new PlexMovieLibrary(plex)).verify(movie,outputs.map(row=>row.serverPath))
          : series && episodes.every(row=>row.episodes.length===1) && await (ports.packLibrary ?? packPlayback(plex)).verify(series,episodes);
        if (!verified) throw Error("Plex no longer verifies the selected version");
        return verifyAnchor(candidate,daemon,active);
      }};
  };
}

// Withdrawal uses the same managed transfer proof and claim as replacement.
// The work is only a scheduling hint. Rebuild all item claims and their
// grace deadlines even when resuming a previously journalled operation.
export function withdrawnRegistration(db:Database) {
  const store=registrationRetirement(db);
  return (work:string,binding:RetirementBinding)=>{
    const origin=store.withdrawnOrigin(work,{clientId:binding.clientId,infoHash:binding.hash});
    if (!origin || origin.transferId!=="torrent:"+binding.clientId+":"+binding.hash || binding.media==="books")
      throw Error("No attributable withdrawn source");
    const source=observed(db,origin,binding);
    const digest=retirementDigest([work,origin,source.evidence,binding.bindingDigest]);
    async function verify(_candidate:RetirementDaemonSnapshot,_daemon:RetirementDaemon,active:()=>void) {
      active();
      await assertVideoStorage(settings(db),path.join(path.dirname(binding.root),"objects"));
      active();
      source.validate(false);
      return digest;
    }
    return { digest,candidate:source.record,verify,verifyAnchor:verify,
      history:{versionId:origin.versionId,acquisitionId:origin.acquisitionId,withdrawnWork:work} };
  };
}
