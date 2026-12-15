import { acceptCandidate } from "@podible/engine/rules";
import { discover } from "@podible/engine/choices";
import { durableStep } from "../worker/context";
import { evaluateVideoQuality, videoFactsSchema } from "@podible/video/quality";
import { z } from "zod";
import type { ReleaseSearch } from "../media/offers";
import { RejectedRelease } from "@podible/engine/acquisition";
import { providerStep, waitForIndexers } from "../worker/provider-step";
import { refreshFeedOffer } from "../media/feed-offers";
import { reviewedSelection } from "../worker/video-selection";

import type { MovieRun } from "./acquisition-input";

const review = z.object({facts:videoFactsSchema,reason:z.string()});

export function search(run: MovieRun) {
  const {
    ctx, services, repo, acquisition, target, movie, settings, active, manual, initial, policy,
    current, replacingNukedCurrent, improvesOrRepairs, emit, priorKeys, excluded, retry,
  } = run;
  const choices = reviewedSelection(ctx.repo,excluded,{media:"movie",targetId:target.id},acquisition.id,
    [ctx.repo.jobExecutionGeneration(run.job.id),run.configuration,target.revision,initial.currentVersionId,policy,settings.movies.maximumReleaseBytes,
      manual.manualOffer?.key,manual.feedOffers?.map(o => o.key)],review);
  const alreadyTried = (key: string) => priorKeys.has(key) && manual.manualOffer?.key !== key;
  const select = async (attempt: number) => {
    const prefix = `movie:attempt:${attempt}`;
    const saved = choices.restoreChoice(attempt, offer => !manual.manualOffer && !alreadyTried(offer.key) &&
      (offer.sizeBytes === null || offer.sizeBytes <= (settings.movies.maximumReleaseBytes ?? Infinity)));
    if (saved === "skip" || (saved && alreadyTried(saved.offer.key))) return "retry" as const;
    const useFeed = Boolean(
      manual?.feedOffers &&
        (!retry.feedDownloadFailed ||
          manual.feedOffers.some((offer) => !excluded.find(offer.key,offer.infoHash))),
    );
    emit(
      `${attempt}:search`,
      useFeed ? "selecting" : "searching",
      useFeed
        ? "Considering releases received from indexer feeds"
        : retry.feedDownloadFailed
          ? "Searching for a replacement after a failed feed download"
          : attempt
            ? "Searching for another release; previous downloads are retained"
            : "Searching movie releases",
    );
    const { offer, selection, selectedInfoHash } = await (async () => {
      if (saved) return {
        offer:saved.offer,selection:{...saved.review,offerKey:saved.offer.key},selectedInfoHash:saved.offer.infoHash,
      };
      const phaseFor = (wave: number) => wave ? `${prefix}:indexer-wave:${wave}` : prefix;
      return discover({
        search: wave => providerStep<ReleaseSearch>(
          ctx,
          `${phaseFor(wave)}:search`,
          async () =>
            useFeed && manual?.feedOffers
              ? { offers: manual.feedOffers, warnings: [] }
              : attempt === 0 && manual?.manualOffer
                ? { offers: [manual.manualOffer], warnings: [] }
                : services.search(movie),
        ),
        async review(search, wave) {
          const phase = phaseFor(wave);
          const candidates = search.offers
            .map((offer) => refreshFeedOffer(ctx.repo, "movie", offer))
            .filter(
              (offer) =>
                !excluded.find(offer.key,offer.infoHash) &&
                !ctx.repo.releaseHealth.isOfferBlocked(offer) &&
                !alreadyTried(offer.key),
            )
            .filter(
              (offer) =>
                offer.sizeBytes === null ||
                offer.sizeBytes <= (settings.movies.maximumReleaseBytes ?? Infinity),
            );
          if (
            attempt === 0 &&
            manual?.manualOffer &&
            !excluded.find(manual.manualOffer.key,manual.manualOffer.infoHash) &&
            !ctx.repo.releaseHealth.isOfferBlocked(manual.manualOffer) &&
            !candidates.some((offer) => offer.key === manual.manualOffer!.key)
          )
            candidates.push(manual.manualOffer);
          emit(
            `${attempt}:select`,
            "selecting",
            "Checking movie identity, cut and quality",
          );
          const repairVersion = replacingNukedCurrent()
            ? (initial.currentVersionId ?? target.active_version_id) : null;
          const selection = await durableStep(
            ctx,
            `${phase}:select${repairVersion === null ? "" : `:nuke:${repairVersion}`}`,
            async () => {
              const selected = await services.decider.select({
                movie,
                policy,
                offers: candidates.map((offer) =>
                  refreshFeedOffer(ctx.repo, "movie", offer),
                ),
                // Equal quality may repair a trusted nuke; local gates still prohibit downgrades.
                current: repairVersion === null ? current : null,
                allowDecisions: attempt === 0 && wave === 0 && repairVersion === null && !useFeed && !manual?.manualOffer &&
                  candidates.length === search.offers.length && !search.deferred?.length && !search.warnings.length,
              });
              if (
                manual?.manualOffer &&
                attempt === 0 &&
                selected.offerKey !== manual.manualOffer.key
              )
                throw new Error(
                  "The selected manual release did not pass semantic review",
                );
              if (
                selected.offerKey &&
                !candidates.some((offer) => offer.key === selected.offerKey)
              )
                throw new Error("Selection references an unknown release");
              const {alternatives: backups,...selection} = selected;
              ctx.repo.transaction(() => {
                active();
                if (selected.offerKey) {
                  const selectedOffer = candidates.find(offer => offer.key === selected.offerKey)!;
                  const copies = (selected.matchingOffers ?? []).map(copy => {
                    const known = candidates.find(offer => offer.key === copy.key);
                    if (!known) throw new Error("Selection copy references an unknown release");
                    return known;
                  });
                  const alternatives = manual.manualOffer ? [] : (backups ?? []).map(({offer,review}) => {
                    const known = candidates.find(candidate => candidate.key === offer.key);
                    if (!known) throw new Error("Selection alternative references an unknown release");
                    return {offer:known,review};
                  });
                  choices.save(attempt,selectedOffer,selection,copies,alternatives);
                }
                repo.decision(acquisition.id, { ...manual,selection,attempt });
              });
              return selection;
            },
          );
          // A report arriving during selection invalidates the old "no upgrade" decision.
          const invalidated = !selection.offerKey && repairVersion === null && replacingNukedCurrent();
          const offer = candidates.find(
            (entry) => entry.key === selection.offerKey,
          );
          return { picked:!!offer, invalidated, result:{
            offer, selection, selectedInfoHash:search.offers.find(entry => entry.key === selection.offerKey)?.infoHash ?? offer?.infoHash ?? null,
          } };
        },
        async wait(deferred, wave) {
          active();
          emit(
            `${attempt}:waiting-indexers:${wave}`,
            "searching",
            `Waiting for deferred indexers: ${deferred.map((source) => source.provider).join(", ")}`,
          );
          await waitForIndexers(ctx, `${phaseFor(wave)}:wait-indexers`, deferred, wave);
        },
      });
    })();
    if (selection.offerKey && ctx.repo.releaseHealth.isOfferBlocked({ key: selection.offerKey, infoHash: selectedInfoHash })) {
      emit(`${attempt}:nuked-selection`, "replacing", "Confirmed defective release excluded; looking for another source");
      return new RejectedRelease("blocked",selection.offerKey,selectedInfoHash ?? undefined);
    }
    if (!offer) {
      emit(
        "blocked",
        current ? "retained" : retry.capacityProblem ? "blocked" : "waiting",
        retry.capacityProblem ?? (current ? selection.reason : "No matching release has been found yet. Watching incoming indexer releases automatically."),
      );
      await durableStep(ctx, "movie:finish-no-candidate", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done" as const;
    }
    const provisional = evaluateVideoQuality(policy, selection.facts);
    if (!acceptCandidate("release", {
      eligibility: provisional.eligibility,
      improvesOrRepairs: () => improvesOrRepairs(selection.facts),
    })) {
      emit(
        `${attempt}:reject`,
        "retained",
        provisional.reasons.join("; ") ||
          "Release does not improve the current version",
      );
      return new RejectedRelease("not-improved",offer.key,selectedInfoHash ?? undefined);
    }
    return { attempt, prefix, offer, selection, restored:!!saved };
  };

  return { select };
}
