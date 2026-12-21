import { z } from "zod";
import type { Listing, Work } from "@podible/engine/item";
import { reuseDigest } from "./reuse-digest";

// Only opaque identifiers cross checkpoints. Provider credentials, paths and
// release bodies are never part of the job or supplied by the requesting user.
const key = z.string().trim().min(1).max(512);
export const catalogWork = z.strictObject({
  workId: key, items: z.array(z.strictObject({ id: key, format: key, policyKey: key })).min(1)
    .refine(items => new Set(items.map(item => item.id)).size === items.length, "Duplicate catalog item"),
}) satisfies z.ZodType<Work>;
const transfer = z.strictObject({ id: key, clientId: key, nativeId: key });
export const itemOffer = z.strictObject({
  release: z.strictObject({ id: key, provider: key, externalId: key }) satisfies z.ZodType<Listing>, transfer,
});
export const selection = itemOffer.extend({matchingCopies:itemOffer.array().max(2000).optional()});
export const releaseChoice = z.strictObject({parts:z.tuple([itemOffer]).rest(itemOffer)});
export type ReleaseChoice = z.infer<typeof releaseChoice>;
export function orderedChoice(writer:number, position:number) {
  return {id:"choice:"+writer+":"+position,writer};
}
export const feedSource = z.strictObject({
  family:key, releaseIds:z.array(z.number().int().positive()).min(1).max(2000),
});
export const itemCommand = z.strictObject({
  v: z.literal(1), workId: key, id: z.string().uuid(), action: z.enum(["initial","upgrade","recovery","retire"]),
  feed:feedSource.optional(),
}).refine(command=>!command.feed || command.action==="initial");
export type ItemCommand = z.infer<typeof itemCommand>;
export function itemJobKey(id:string,feed?:ItemCommand["feed"]) {
  return "item-job:"+id+(feed ? ":"+reuseDigest(feed) : "");
}
export type Selection = z.infer<typeof selection>;
export type Transfer = Selection["transfer"];
