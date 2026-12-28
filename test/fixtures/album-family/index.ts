export const album = { family: "album", catalogId: "live-set" };
export const workId = "album:live-set";
export const tracks = ["opening", "encore"].map(name => ({
  id: `${workId}:track:${name}`, format: "album-track", policyKey: "lossless",
}));
export const itemIds = tracks.map(track => track.id).sort();
