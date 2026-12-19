export function movieFeedFacts(policyHash: string, version: number, nukedSourceId?: number) {
  return {
    revision: policyHash + ":" + version + (nukedSourceId === undefined ? "" : `:nuke:${nukedSourceId}`),
    repair: nukedSourceId !== undefined,
  };
}
