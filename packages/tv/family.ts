import type { ItemPolicy } from "@podible/engine/rules";
import { assessCandidate, rankVideo, videoAssignments, type VideoEvidence } from "@podible/video/family";
import type { ImportEvidence } from "@podible/video/import";
import { assessTvImport, type TvImportPlan } from "./import";
import { tvLink } from "./plex";

type TvEvidence = VideoEvidence & {
  catalog: { targetId:number; policyKey:string; episodeIds:readonly number[] };
  coverage: { plan: TvImportPlan; inspection: ImportEvidence; reusable: boolean;
    promotion: Parameters<typeof assessTvImport>[3] };
  publication: { entry: Parameters<typeof tvLink>[0]; targetId: number;
    coordinates: Parameters<typeof tvLink>[3]; extension: string };
};

export const tvFamily = {
  family: "tv",
  catalog(seriesId, {targetId,policyKey,episodeIds}) {
    return { workId: "tv:" + seriesId, items: episodeIds.map(id => ({
      id: "tv:" + targetId + ":" + id, format: "tv", policyKey,
    })) };
  },
  rank: rankVideo,
  assess: assessCandidate,
  coverage(scope, files, { plan, inspection, reusable, promotion }) {
    const decision = assessTvImport(plan, inspection, reusable, promotion);
    const target = /^tv:\d+:/.exec(scope.items[0]?.id ?? "")?.[0];
    if (!target || scope.items.some(item => !item.id.startsWith(target))) throw Error("Mismatched TV target");
    return videoAssignments(scope, files, inspection, "eligible" in decision ? {
      eligible:decision.eligible,
      assignments:decision.eligible.flatMap(({file,mapping}) => mapping.episodeIds.map(id => ({
        itemId:target+id, fileIds:[String(file.index)],
      }))),
    } : decision);
  },
  publication(_itemId, destinationId, { entry, targetId, coordinates, extension }) {
    return tvLink(entry, targetId, Number(destinationId), coordinates, extension);
  },
} satisfies ItemPolicy<TvEvidence>;
