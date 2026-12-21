import type { admitFeed, FeedCoverage, FeedDemand, FeedMatch } from "@podible/engine/feed";
import type { FeedEntry, IdentityAdapter } from "./feed-identity";
import type { LibraryFormat } from "@podible/application/formats";

export type Listing = FeedEntry & {
  result: { mediaType: LibraryFormat; sizeBytes: number | null; seeders: number | null; infoHash: string | null };
};

export type FeedOffer = {
  inboxId: number; key: string; title: string; provider: string; sizeBytes: number | null;
  seeders: number | null; attributes: Record<string, unknown>;
};

export type FeedRouting<R,T,M extends FeedMatch,S,B> = FeedCoverage<S,B> & {
  inventory: Iterable<R>;
  lookup(item:T): R | null | undefined;
  project(scope:S): T;
  decisionScope: string;
  adapter: IdentityAdapter<T,M>;
  match(batch:T[],joint:boolean): Promise<M[]>;
};

export type VideoFeed = {
  jobId:number;
  entries: (Listing & { feed_id: string; release_key: string; content_key: string; first_seen_at: string })[];
  offers: FeedOffer[];
  shareIdentity?:1;
};

export type VideoRouting<R,S,B> = {
  demand(row:R): Iterable<FeedDemand>;
  evaluateAdmitted(row:R,admitted:NonNullable<ReturnType<typeof admitFeed>>): S | null;
  upgrade(batch:B): boolean;
  evidence?(batch:B,current:S,indexes:number[],reasons:string[]): object;
};

// Family policy supplies the eligible batches. Only the caller can turn
// a batch into a queued acquisition and record the corresponding receipt.
export type MatchVideoFeed<B> = <R,T,M extends FeedMatch,S extends {revision:string}>(
  routing: FeedRouting<R,T,M,S,B> & VideoRouting<R,S,B>,
)=>Promise<"done">;
