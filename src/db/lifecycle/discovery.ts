import { bookFormats } from "@podible/application/formats";
import { bookDiscovery, directedSearch } from "@podible/application/book-search";

export function bookScope(payload: string|null) {
  const input = bookDiscovery.parse(JSON.parse(payload ?? "{}"));
  const attached = input.audioEditionRequestId !== undefined || input.repairReviewJobId !== undefined || input.audioEdition !== undefined;
  return {
    media: input.media?.length ? [...new Set(input.media)] : bookFormats,
    action: input.repairReviewJobId !== undefined || input.priorFailure ? "recovery" as const
      : input.considerUpgrade ? "upgrade" as const : "initial" as const,
    // A manually selected copy fulfills the ordinary format. A limited
    // search, repair or requested performance cannot promise that.
    specific: (!input.fixedSelection && directedSearch(input)) || attached || input.feedCandidateIds !== undefined,
    independent: input.oneShot === true || attached,
  };
}
