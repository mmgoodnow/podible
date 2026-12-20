export const TEXT_AGENT_MODEL = "gpt-6-luna";

// Build defaults only. Replay overrides must not change the advertised policy.
export const feedRoutingDefaults = {
  tv_feed: { responsesOnly: true, tableResponses: true },
} as const;
