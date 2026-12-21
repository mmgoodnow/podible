import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { useAcquisitionEvents } from "./acquisition-events";
import { bookClaims, bookRequests, videoCards } from "./screen-status";
import { rpc, useTRPC } from "./rpc";
import type { LibraryFilter } from "./search-relevance";
import { ScreenCard } from "./screen-card";

export function useViewer(media: LibraryFilter, query = "") {
  const trpc = useTRPC();
  const cache = useQueryClient();
  const moviesShown = media === "all" || media === "movies";
  const tvShown = media === "all" || media === "tv";
  const booksShown = media === "all" || media === "books";
  const movies = useQuery(trpc.requests.list.queryOptions({}, { enabled: moviesShown }));
  const tv = useQuery(trpc.tv.requestCards.queryOptions({}, { enabled: tvShown }));
  // requests.list is strict: keep React Query's direction off the wire.
  const bookPage = { family: "book", limit: 100 };
  const books = useInfiniteQuery({
    enabled: booksShown,
    queryKey: trpc.requests.list.infiniteQueryKey(bookPage),
    initialPageParam: undefined as number | undefined,
    queryFn: ({ pageParam, signal }) => rpc.requests.list.query({ ...bookPage, cursor: pageParam }, { signal }),
    getNextPageParam: page => "nextCursor" in page ? page.nextCursor : undefined,
  });
  const published = useQuery(trpc.catalog.available.queryOptions({ query, limit: 50 },
    { enabled: moviesShown || tvShown, trpc: { abortOnUnmount: true } }));
  useAcquisitionEvents(true, () => {
    void cache.invalidateQueries({ queryKey: trpc.requests.list.pathKey() });
    void cache.invalidateQueries({ queryKey: trpc.tv.requestCards.pathKey() });
    void cache.invalidateQueries({ queryKey: trpc.catalog.available.pathKey() });
    void cache.invalidateQueries({ queryKey: trpc.catalog.recent.pathKey() });
  });
  const cards = videoCards(published.data, moviesShown ? movies.data?.requests ?? [] : [], tvShown ? tv.data?.requests ?? [] : [])
    .filter(card => card.media === "movie" ? moviesShown : tvShown);
  const requested = bookRequests(books.data?.pages.flatMap(page => "catalog" in page ? page.catalog : []) ?? []);
  const claim = books.isPending ? () => null : bookClaims(requested, books.hasNextPage || books.isError);
  const sources = [
    ...(moviesShown ? [movies] : []), ...(tvShown ? [tv] : []), ...(booksShown ? [books] : []),
    ...(moviesShown || tvShown ? [published] : []),
  ];
  return { books, movies, tv, published, cards, requested, claim, sources, moviesShown, tvShown, booksShown };
}

export function videoCard({ key, ...card }: ReturnType<typeof videoCards>[number]) {
  return <ScreenCard key={key} {...card} />;
}
