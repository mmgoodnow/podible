import { OperationDeferred } from "@podible/operations/store";
import { feedDecisions } from "../media/feed-decisions";
import type { BaseTurn, HandlerKind, Turn } from "./turn";
import { z } from "zod";

const checkpoint = z.object({
  v: z.literal(1), decisions: z.json(),
  retries: z.number().int().nonnegative().optional(), // Earlier checkpoints counted provider waits.
  feeds: z.record(z.string(), z.union([z.literal("committed"), z.object({
    status: z.number().int().nullable(), retryAt: z.number().nullable(), previous: z.string().nullable(),
  }).strict()])).default({}),
  research: z.record(z.string(), z.json()).default({}),
}).strict();

export function handlerTurn(base: BaseTurn): Turn<HandlerKind> {
  const { retries: _, ...state } = checkpoint.parse(base.state_json ? JSON.parse(base.state_json) : { v: 1, decisions: {} });
  const save = () => base.checkpoint(state);
  return {
    ...base,
    feedDecisions: feedDecisions(state.decisions, next => {
      state.decisions = next;
      save();
    }),
    syncReceipts: {
      feed: key => Object.hasOwn(state.feeds, key) ? state.feeds[key] : undefined,
      recordFeed(key, value) {
        state.feeds[key] = value;
        save();
      },
      research: key => Object.hasOwn(state.research, key) ? state.research[key] : undefined,
      recordResearch(key, value) {
        state.research[key] = value;
        save();
      },
    },
    deferProvider(ms) {
      base.active();
      throw new OperationDeferred(Math.max(1000, Math.ceil(ms)), { wakeable: true });
    },
  };
}
