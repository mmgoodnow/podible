import { dispatchSnatchGroup, rejectedSnatch } from "../../src/library/service";

export async function runSnatchGroup(...args:Parameters<typeof dispatchSnatchGroup>) {
  const {group,assertAssigned} = await dispatchSnatchGroup(...args);
  if (!group.results.some(rejectedSnatch)) assertAssigned();
  return group;
}
