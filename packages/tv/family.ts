import { itemKey, type ItemPolicy } from "@podible/engine/rules";
import { assessCandidate, rankVideo, videoAssignments, type VideoEvidence } from "@podible/video/family";
import type { ImportEvidence } from "@podible/video/import";
import { assessTvImport, type TvImportPlan } from "./import";
import { tvLink } from "./plex";

type TvEvidence = VideoEvidence & {
  catalog: readonly number[];
  coverage: { plan: TvImportPlan; inspection: ImportEvidence; reusable: boolean;
    promotion: Parameters<typeof assessTvImport>[3] };
  publication: { entry: Parameters<typeof tvLink>[0]; targetId: number;
    coordinates: Parameters<typeof tvLink>[3]; extension: string };
};

export const tvFamily = {
  family: "tv",
  catalog(seriesId, episodeIds) {
    return { workId: "tv:" + seriesId, items: episodeIds.map(id => ({
      id: itemKey({ media: "tv", id }), format: "tv", policyKey: "tv:" + seriesId,
    })) };
  },
  rank: rankVideo,
  assess: assessCandidate,
  coverage(scope, files, { plan, inspection, reusable, promotion }) {
    return videoAssignments(scope, files, inspection, assessTvImport(plan, inspection, reusable, promotion));
  },
  publication(_itemId, destinationId, { entry, targetId, coordinates, extension }) {
    return tvLink(entry, targetId, Number(destinationId), coordinates, extension);
  },
} satisfies ItemPolicy<TvEvidence>;
