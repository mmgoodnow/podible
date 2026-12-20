import type { ItemPolicy, Work } from "@podible/engine/item";

export const album = { family: "album", catalogId: "live-set" };
export const workId = "album:live-set";
export const tracks = ["opening", "encore"].map(name => ({
  id: `${workId}:track:${name}`, format: "album-track", policyKey: "lossless",
}));
export const itemIds = tracks.map(track => track.id).sort();

type AlbumEvidence = {
  catalog: Work;
  rank: { mirror: string };
  assess: { current: string | null; recording: string | null };
  coverage: { cues: number };
  publication: { formats: readonly string[] };
};

const position = (id:string) => tracks.findIndex(track => track.id === id);

export const albumPolicy: ItemPolicy<AlbumEvidence> = {
  family: album.family,
  catalog(_id, work) {
    return { workId: work.workId, items: work.items.map(({ id }) => {
      const track = tracks.find(track => track.id === id);
      if (!track) throw new Error("Unknown album track");
      return track;
    }) };
  },
  rank(scope, offers, { mirror }) {
    const wanted = { initial: "original", upgrade: "remaster", reuse: mirror }[scope.action];
    return offers.flatMap((candidate, i) => candidate.externalId === wanted ? [[i]] : []);
  },
  assess(_item, choice, inspection, { current, recording }) {
    const edition = inspection.phase === "release" ? choice[0]!.externalId : recording;
    return { eligibility: "eligible", improvement: current === "original" && edition === "remaster" ? "better" : "unknown" };
  },
  coverage(scope, files, { cues }) {
    if (files.length !== 1) throw new Error("Expected one continuous recording");
    return scope.items.filter(item => position(item.id) >= 0 && position(item.id) < cues)
      .map(item => ({ itemId: item.id, fileIds: [files[0]!.id] }));
  },
  publication(itemId, destinationId, { formats }) {
    const track = tracks.find(track => track.id === itemId);
    if (!track || !formats.includes(track.format)) throw new Error("Unsupported album track");
    return destinationId;
  },
};

export const orderedAlbumPolicy = { ...albumPolicy, position };
