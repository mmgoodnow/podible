import type { ItemPolicy, Listing, Work } from "@podible/engine/item";

export const album = { family: "album", catalogId: "live-set" };
export const workId = "album:live-set";
export const tracks = ["opening", "encore"].map(name => ({
  id: `${workId}:track:${name}`, format: "album-track", policyKey: "lossless",
}));
export const itemIds = tracks.map(track => track.id).sort();

// This catalog has two physical editions: one continuous recording with
// cue points, or a numbered disc for each set. Provider IDs are opaque.
export type Disc = {
  workId:string;
  pressing:string;
  edition:string;
  number:number;
  total:number;
};
type Catalog = { discs?:readonly (Disc & {releaseId:string})[] };
type AlbumEvidence = {
  catalog: Work;
  rank: Catalog & { mirror: string };
  assess: Catalog & { current: string | null; recording: string | null; tag?:Disc };
  coverage: { cues: number; tags?:readonly (Disc & {fileId:string})[] };
  publication: { formats: readonly string[] };
};

const position = (id:string) => tracks.findIndex(track => track.id === id);

function complete(discs:readonly Disc[]) {
  const first = discs[0];
  return !!first?.pressing && !!first.edition && first.total === discs.length &&
    (first.total === 1 || first.total === tracks.length) &&
    discs.every((disc,i) => disc.workId === workId && disc.pressing === first.pressing &&
      disc.edition === first.edition && disc.total === first.total && disc.number === i+1);
}

function releaseDisc(offer:Listing, catalog:Catalog) {
  const matches = catalog.discs?.filter(disc=>disc.releaseId === offer.id) ?? [];
  if (matches.length > 1) throw Error("Ambiguous album listing");
  return matches[0];
}

export const albumPolicy: ItemPolicy<AlbumEvidence> = {
  family: album.family,
  catalog(_id, work) {
    return { workId: work.workId, items: work.items.map(({ id }) => {
      const track = tracks.find(track => track.id === id);
      if (!track) throw new Error("Unknown album track");
      return track;
    }) };
  },
  rank(scope, offers, catalog) {
    const wanted = { initial:"original", recovery:"original", upgrade:"remaster", reuse:catalog.mirror }[scope.action];
    const groups = new Map<string,{index:number;disc:Disc}[]>();
    const recordings:number[][] = [];
    for (const [index,offer] of offers.entries()) {
      const disc = releaseDisc(offer,catalog);
      if (!disc) {
        if (offer.externalId === wanted) recordings.push([index]);
        continue;
      }
      const group = groups.get(disc.pressing) ?? [];
      group.push({index,disc});
      groups.set(disc.pressing,group);
    }
    const sets:number[][] = [];
    for (const group of groups.values()) {
      group.sort((a,b)=>a.disc.number-b.disc.number);
      if (!complete(group.map(row=>row.disc)) || group[0]!.disc.edition !== wanted) continue;
      // Prefer individually mastered sets over a continuous fallback.
      (group.length > 1 ? sets : recordings).push(group.map(row=>row.index));
    }
    return [...sets,...recordings];
  },
  assess(item, choice, inspection, evidence) {
    const {current,recording,tag} = evidence;
    const discs = choice.flatMap(offer=>releaseDisc(offer,evidence) ?? []);
    if (choice.length > 1 || discs.length || tag) {
      const disc = discs[discs.length === 1 ? 0 : position(item.id)];
      if (!disc || discs.length !== choice.length || !complete(discs) ||
          (inspection.phase === "imported" && (!tag || tag.workId !== disc.workId ||
            tag.pressing !== disc.pressing || tag.edition !== disc.edition ||
            tag.number !== disc.number || tag.total !== disc.total)))
        return {eligibility:"ineligible",improvement:"unknown"};
    }
    const edition = discs[0]?.edition ?? (inspection.phase === "release" ? choice[0]!.externalId : recording);
    return { eligibility:"eligible", improvement:current === "original" && edition === "remaster" ? "better" : "unknown" };
  },
  coverage(scope, files, { cues, tags = [] }) {
    if (!files.length || new Set(files.map(file=>file.id)).size !== files.length) return [];
    const ordered = [...tags].sort((a,b)=>a.number-b.number);
    if (ordered.length || files.length > 1) {
      if (!complete(ordered) || ordered.length !== files.length ||
          !files.every(file=>ordered.some(tag=>tag.fileId === file.id))) return [];
    }
    return scope.items.flatMap(item=>{
      const index = position(item.id);
      if (index < 0 || index >= cues) return [];
      return [{itemId:item.id,fileIds:[files.length === 1 ? files[0]!.id : ordered[index]!.fileId]}];
    });
  },
  publication(itemId, destinationId, { formats }) {
    const track = tracks.find(track => track.id === itemId);
    if (!track || !formats.includes(track.format)) throw new Error("Unsupported album track");
    return destinationId;
  },
};

export const orderedAlbumPolicy = { ...albumPolicy, position };
