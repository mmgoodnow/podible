import { acceptCandidate } from "@podible/engine/rules";
import { durableStep } from "../worker/context";
import { evaluateVideoQuality, videoFactsSchema } from "@podible/video/quality";
import { z } from "zod";
import { RejectedRelease } from "@podible/engine/acquisition";
import { reviewedSelection } from "../worker/video-selection";
import { capacityStop } from "../media/download-capacity";

import type { MovieRun } from "./acquisition-input";

const review = z.object({facts:videoFactsSchema,reason:z.string()});

export function search(run: MovieRun) {
  const {
    ctx, services, repo, acquisition, target, movie, settings, active, manual, initial, policy,
    current, replacingNukedCurrent, improvesOrRepairs, emit, history,
  } = run;
  const choices = reviewedSelection(ctx.repo,history,{media:"movie",targetId:target.id},acquisition.id,
    [ctx.repo.jobExecutionGeneration(run.job.id),run.configuration,target.revision,initial.currentVersionId,policy,settings.movies.maximumReleaseBytes,
      manual.manualOffer?.key,manual.feedOffers?.map(o => o.key)],review);
  const options = (attempt:number,replacing=false):Parameters<typeof choices.choose>[0] => {
    const prefix = `movie:attempt:${attempt}`;
    return {
      ctx, prefix, position:attempt, active, maximumBytes:settings.movies.maximumReleaseBytes,
      input:manual.manualOffer ? {kind:"fixed",offer:manual.manualOffer} :
        manual.feedOffers ? {kind:"feed",offers:manual.feedOffers} : {kind:"search"},
      search:() => services.search(movie),
      starting(source) {
        emit(`${attempt}:${replacing ? "backup" : "search"}`,source === "feed" ? "selecting" : "searching",
          source === "feed" ? "Considering releases received from indexer feeds" :
          manual.feedOffers ? "Searching for a replacement after a failed feed download" :
          attempt || replacing ? "Searching for another release; previous downloads are retained" : "Searching movie releases");
      },
      waiting(providers,wave) {
        emit(`${attempt}:waiting-indexers:${wave}`,"searching","Waiting for deferred indexers: "+providers.join(", "));
      },
      repair:() => replacingNukedCurrent() ? initial.currentVersionId ?? target.active_version_id : null,
      async review(offers,{allowDecisions,repair}) {
        emit(`${attempt}:select`,"selecting","Checking movie identity, cut and quality");
        const selected = await services.decider.select({
          movie,policy,offers,allowDecisions,
          // Equal quality can repair a confirmed defect. Local gates still prohibit downgrades.
          current:repair === null ? current : null,
        });
        function known(key:string) {
          const offer = offers.find(o => o.key === key);
          if (!offer) throw new Error("Selection references an unknown release");
          return offer;
        }
        return {
          offer:selected.offerKey ? known(selected.offerKey) : null,
          review:{facts:selected.facts,reason:selected.reason},
          matchingOffers:selected.matchingOffers?.map(o => known(o.key)),
          alternatives:selected.alternatives?.map(({offer,review}) => ({offer:known(offer.key),review})),
        };
      },
      record({offer,review,matchingOffers}) {
        repo.decision(acquisition.id,{ ...manual,selection:{...review,offerKey:offer?.key ?? null,matchingOffers},attempt });
      },
    };
  };
  const eligible = ({facts}:z.infer<typeof review>) => acceptCandidate("release", {
    eligibility:evaluateVideoQuality(policy,facts).eligibility, improvesOrRepairs:() => improvesOrRepairs(facts),
  });
  const select = async (attempt:number) => {
    const request = options(attempt);
    const {prefix} = request;
    const choice = await choices.choose(request);
    if (choice === "retry") return choice;
    if (choice instanceof RejectedRelease) {
      if (choice.reason === "blocked")
        emit(`${attempt}:nuked-selection`, "replacing", "Confirmed defective release excluded; looking for another source");
      return choice;
    }
    const {offer,review:selection} = choice;
    if (!offer) {
      emit(
        "blocked",
        current ? "retained" : history.capacityBlocked ? "blocked" : "waiting",
        history.capacityBlocked ? capacityStop : (current ? selection.reason : "No matching release has been found yet. Watching incoming indexer releases automatically."),
      );
      await durableStep(ctx, "movie:finish-no-candidate", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done" as const;
    }
    if (!eligible(selection)) {
      const provisional = evaluateVideoQuality(policy, selection.facts);
      emit(
        `${attempt}:reject`,
        "retained",
        provisional.reasons.join("; ") ||
          "Release does not improve the current version",
      );
      return new RejectedRelease("not-improved",offer.key,offer.infoHash ?? undefined);
    }
    return { attempt, prefix, offer, selection:{...selection,offerKey:offer.key}, restored:choice.restored };
  };

  return { select, canReplace:(attempt:number,hash:string) => choices.canReplace(options(attempt,true),hash,eligible) };
}
