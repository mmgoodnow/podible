import type { Transition } from "../db/operations";
import { feedDecisions } from "../media/feed-decisions";
import type { BaseTurn, HandlerKind, Turn } from "./binding";
import { z } from "zod";

const cooldown = z.object({
  v: z.literal(1), retries: z.number().int().nonnegative(), decisions: z.json(),
  feeds: z.record(z.string(), z.union([z.literal("committed"), z.object({
    status: z.number().int().nullable(), retryAt: z.number().nullable(), previous: z.string().nullable(),
  }).strict()])).default({}),
  research: z.record(z.string(), z.json()).default({}),
}).strict();

export function handlerTurn(base: BaseTurn) {
  const state = cooldown.parse(base.state_json ? JSON.parse(base.state_json) : { v: 1, retries: 0, decisions: {} });
  const save = () => base.checkpoint(state);
  let delay = 0;
  const wait = new Error("Operation waiting");
  const turn: Turn<HandlerKind> = {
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
      delay = Math.max(1000, Math.ceil(ms));
      throw wait;
    },
  };
  return {
    turn,
    suspension(error: unknown): Transition {
      if (error !== wait) throw error;
      return { to: "waiting", stage: base.stage, deadline: Date.now() + delay,
        state: { ...state, retries: state.retries + 1 } };
    },
  };
}
