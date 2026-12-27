import { catalogWork } from "@podible/application/item-command";
import type { Work } from "@podible/engine/item";

type Receipt = { requestId: string; acquisitionId: string | null };
type Request = { requestId: string };

export async function requestItems(d: {
  resolve(catalogId: string): Promise<Work>;
  requestMine(work: Work): Receipt;
}, { catalogId }: { family: string; catalogId: string }) {
  const work = catalogWork.parse(await d.resolve(catalogId));
  return d.requestMine(work);
}

type RegisteredRequest = { requireRegisteredFamily(requestId: string): void };

export function upgradeItems(d: RegisteredRequest & { upgradeMine(id: string): Receipt }, { requestId }: Request) {
  d.requireRegisteredFamily(requestId);
  return d.upgradeMine(requestId);
}

export function reuseItems(d: RegisteredRequest & { discoverMine(id: string): Promise<{requestId:string; jobId:number|null}> }, { requestId }: Request) {
  d.requireRegisteredFamily(requestId);
  return d.discoverMine(requestId);
}

export function withdrawItems(d: RegisteredRequest & { withdrawMine(id: string): {requestId:string;jobId:number|null} }, { requestId }: Request) {
  d.requireRegisteredFamily(requestId);
  return d.withdrawMine(requestId);
}
