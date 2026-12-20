import type { FileRecord, ItemFamily, ItemPolicy, ItemScope, Listing } from "@podible/engine/item";

export const album = { family: "album", catalogId: "live-set" };
export const workId = "album:live-set";
export const tracks = ["opening", "encore"].map(name => ({
  id: `${workId}:track:${name}`, format: "album-track", policyKey: "lossless",
}));
export const itemIds = tracks.map(track => track.id).sort();

export const position: NonNullable<ItemFamily["position"]> = id => tracks.findIndex(track => track.id === id);

function rank(mirror: string, scope: ItemScope, offers: readonly Listing[]) {
  const wanted = { initial: "original", upgrade: "remaster", reuse: mirror }[scope.action];
  return offers.flatMap((candidate, i) => candidate.externalId === wanted ? [[i]] : []);
}

export function albumPolicy(evidence:{readonly mirror:string;readonly complete:boolean;ids:ReadonlyMap<string,string>}):ItemPolicy {
  return {
    family: album.family,
    catalog(_id, work) {
      return { workId: work.workId, items: work.items.map(({ id }) => {
        const track = tracks.find(track => track.id === id);
        if (!track) throw new Error("Unknown album track");
        return track;
      }) };
    },
    rank: (scope, offers) => rank(evidence.mirror, scope, offers),
    assess: assessment(name => evidence.ids.get(name)),
    coverage: (scope, files) => coverage(evidence.complete, scope, files),
    publication(itemId, destinationId) {
      if (!tracks.some(track => track.id === itemId)) throw new Error("Unknown album track");
      return destinationId;
    },
  };
}

function assessment(discId:(name:string)=>string|undefined): ItemFamily["assess"] {
  return (item,choice,evidence) => {
    const original = !!item.files[0] && item.files[0].id === discId("original");
    const remaster = evidence.phase === "release" ? choice[0]!.externalId === "remaster"
      : !!evidence.files[0] && evidence.files[0].id === discId("remaster");
    return { eligibility: "eligible", improvement: original && remaster ? "better" : "unknown" };
  };
}

// Both cue points are on the same continuous recording.
function coverage(complete: boolean, scope: ItemScope, files: readonly FileRecord[]) {
  if (files.length !== 1) throw new Error("Expected one continuous recording");
  const covered = complete ? scope.items : scope.items.slice(0, 1);
  return covered.map(item => ({ itemId: item.id, fileIds: [files[0]!.id] }));
}
