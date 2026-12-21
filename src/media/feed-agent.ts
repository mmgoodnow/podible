import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { z } from "zod";
import { feedEvidenceTable } from "./agent-tables";
import { decisionAgent } from "./decision-agent";
import { routeFeedWithDecisions, type DecisionsTransport } from "./decisions";
import type { FeedMatch } from "./feed-identity";
import { modelEvidenceText } from "./model-evidence";

const index = z.number().int().nonnegative();
const indexes = z.array(index).min(1);
const match = z.object({targetIndex: index, releaseIndexes: indexes, reason: z.string().min(1).max(1000)});
const filmOutput = z.object({matches: z.array(match)});
const bookOutput = z.object({matches: z.array(match.extend({
  releaseIndexes: indexes.max(100), reason: z.string().trim().min(1).max(1000),
})).max(1000)});

export function feedTitle({title, provider}: {title: string; provider: string}) {
  return {title: modelEvidenceText(title), provider: modelEvidenceText(provider, 120)};
}

type Release = ReturnType<typeof feedTitle> & {
  media?: string;
  attributes: {name: string; value: string}[];
};
type Target<K> = {identity: K; fields: Record<string, unknown>};
type Routing = {
  question: "book_feed" | "movie_feed";
  instructions: string;
  decisionInstructions: string;
  reason: string;
  targetColumns: string[];
  releaseColumns: (keyof Release | "index")[];
};

const bytes = (value: unknown) => Buffer.byteLength(JSON.stringify(value));

// Indexes are local to each model call. Rebase split Responses pages into
// the fallback cohort before Decisions remaps it to the original feed.
export async function matchProjectedFeed<K extends object>(settings: AppSettings, modelProvider: ModelProvider | undefined,
  transport: DecisionsTransport | undefined, targets: Target<K>[], offers: Release[], policy: Routing): Promise<(K & FeedMatch)[]> {
  if (!targets.length || !offers.length) return [];
  const books = policy.question === "book_feed";
  const run = decisionAgent(settings, modelProvider, books ? "book-feed" : "movie");
  const label = books ? "Book RSS" : "RSS";

  async function fallback(cohort: Target<K>[], releases: Release[]) {
    const matches = new Map<string, K & FeedMatch>();
    async function batch(rows: Target<K>[], page: Release[], offset: number): Promise<void> {
      const input = {
        targets: rows.map<Record<string, unknown>>(({fields}, index) => ({index, ...fields})),
        releases: page.map((fields, index) => ({index, ...fields})),
      };
      if (bytes(input) > 32 * 1024) {
        if (rows.length > 1 && (page.length === 1 || bytes(input.targets) > bytes(input.releases))) {
          const middle = Math.ceil(rows.length / 2);
          await batch(rows.slice(0, middle), page, offset);
          return batch(rows.slice(middle), page, offset);
        }
        if (page.length === 1) throw Error(label + " identity projection exceeds its input budget");
        const middle = Math.ceil(page.length / 2);
        await batch(rows, page.slice(0, middle), offset);
        return batch(rows, page.slice(middle), offset + middle);
      }
      const table = feedEvidenceTable(input.targets, input.releases, policy.targetColumns, policy.releaseColumns);
      const result = await run(books ? "BookFeedMatcher" : "MovieFeedMatcher", books ? bookOutput : filmOutput,
        policy.instructions + (table ? "\n" + table.legend : ""), table?.compact ?? input);
      for (const {targetIndex, releaseIndexes, reason} of result.matches) {
        const target = rows[targetIndex];
        if (!target || releaseIndexes.some(i => !page[i]))
          throw Error(label + " matcher returned an unknown target or release index");
        if (books && releaseIndexes.some(i => page[i]!.media !== target.fields.media))
          throw Error("Book RSS matcher crossed media types");
        const key = JSON.stringify(target.identity);
        const previous = matches.get(key);
        const ids = new Set(previous?.releaseIndexes);
        for (const i of releaseIndexes) ids.add(offset + i);
        matches.set(key, {
          ...target.identity, releaseIndexes: [...ids],
          reason: previous ? (previous.reason + "\n" + reason).slice(0, 1000) : reason,
        });
      }
    }
    await batch(cohort, releases, 0);
    return [...matches.values()];
  }

  if (!transport || !settings.agents.apiKey.trim()) return fallback(targets, offers);
  return routeFeedWithDecisions({
    settings, transport, targets, offers, question: policy.question, instructions: policy.decisionInstructions,
    targetEvidence: target => target.fields, offerEvidence: offer => offer,
    match: ({identity}, releaseIndexes) => ({...identity, releaseIndexes, reason: policy.reason}),
    fallback,
  });
}
