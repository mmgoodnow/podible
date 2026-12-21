import { itemKey, type ItemPolicy } from "@podible/engine/rules";
import { assessCandidate, rankVideo, videoAssignments, type VideoEvidence } from "@podible/video/family";
import type { ImportEvidence } from "@podible/video/import";
import { assessMovieImport } from "./import";
import { movieLink } from "./plex";

type MovieEvidence = VideoEvidence & {
  catalog: { targetId: number; policyKey: string };
  coverage: { plan: Parameters<typeof assessMovieImport>[0]; inspection: ImportEvidence;
    current: VideoEvidence["assess"]["current"]; confirmedDefect: boolean };
  publication: { movie: Parameters<typeof movieLink>[0]; index: number; extension: string };
};

export const movieFamily = {
  family: "movie",
  catalog(movieId, { targetId, policyKey }) {
    const id = itemKey({ media: "movie", id: targetId });
    return { workId: "movie:" + movieId, items: [{ id, format: "movie", policyKey }] };
  },
  rank: rankVideo,
  assess: assessCandidate,
  coverage(scope, files, { plan, inspection, current, confirmedDefect }) {
    const [item] = scope.items;
    if (scope.items.length !== 1 || !item) throw new Error("Expected one movie target");
    const targetId = Number(item.id.slice("movie:".length));
    return videoAssignments(scope, files, inspection, assessMovieImport(plan, inspection, targetId, current, confirmedDefect));
  },
  publication(itemId, destinationId, { movie, index, extension }) {
    return movieLink(movie, Number(itemId.slice("movie:".length)), Number(destinationId), index, extension);
  },
} satisfies ItemPolicy<MovieEvidence>;
