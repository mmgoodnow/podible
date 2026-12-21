import { useState } from "react";
import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import type { inferRouterOutputs } from "@trpc/server";
import type { AppRouter } from "../../src/trpc";
import { bookViewer } from "../../src/application/viewer";
import { bookStatus } from "./screen-status";
import { useTRPC } from "./rpc";
import { Link, navigate, useLocation } from "./router";
import { BookJacket } from "./content-rail";
import "./book-catalog.css";

export type Book = Extract<inferRouterOutputs<AppRouter>["library"]["get"], { book: unknown }>["book"];
export function bytes(value: number) {
  return value >= 1_000_000_000
    ? `${(value / 1_000_000_000).toFixed(1)} GB`
    : `${(value / 1_000_000).toFixed(1)} MB`;
}
export type BookCandidate =
  inferRouterOutputs<AppRouter>["openlibrary"]["search"]["results"][number];
type Candidate = BookCandidate;

export function Failure({
  error,
  retry,
}: {
  error: { message: string };
  retry?: () => void;
}) {
  return (
    <div className="notice error" role="alert">
      {error.message}{" "}
      {retry && (
        <button className="secondary" onClick={retry}>
          Try again
        </button>
      )}
    </div>
  );
}

function bookLabel(book: Book, mine: boolean) {
  return bookStatus(bookViewer(book.playback, mine)) ||
    (book.status === "error" ? "Needs attention" : "Finding editions");
}

function ExactBookLabel({ bookId }: { bookId: number }) {
  const trpc = useTRPC();
  const { data, isError } = useQuery(trpc.library.get.queryOptions({ bookId }));
  if (isError) return "Request status unavailable";
  return data && "book" in data ? bookLabel(data.book, data.requestedByMe) : "Checking request...";
}

type Claim = (id: number) => boolean | null | undefined;
export function BookLabel({ book, claim }: { book: Book; claim: Claim }) {
  const mine = claim(book.id);
  if (mine === null) return "Checking request...";
  return mine === undefined ? <ExactBookLabel bookId={book.id} /> : bookLabel(book, mine);
}

function BookCard({ book, claim }: { book: Book; claim?: Claim }) {
  return (
    <Link className="book-card" href={`/book/${book.id}`}>
      <div className="jacket">
        <BookJacket title={book.title} author={book.author} url={book.coverUrl} />
      </div>
      <h2>{book.title}</h2>
      <p>{book.author}</p>
      <span className="state">{claim ? <BookLabel book={book} claim={claim} /> : bookLabel(book, false)}</span>
    </Link>
  );
}

type Bootstrap = inferRouterOutputs<AppRouter>["library"]["bootstrap"];
export function useBookPage(q: string, enabled: boolean, initialPage?: Bootstrap) {
  const trpc = useTRPC();
  const options = trpc.library.list.infiniteQueryOptions({ q, limit: 48 }, {
    enabled, getNextPageParam: page => page.nextCursor,
    refetchInterval: q ? false : 15_000, trpc: { abortOnUnmount: true },
  });
  return useInfiniteQuery({
    ...options,
    initialData: initialPage?.q === q ? {
      pages: [initialPage.library], pageParams: [options.initialPageParam],
    } : undefined,
  });
}

export function Library({ initialPage, claim }: { initialPage?: Bootstrap; claim: Claim }) {
  const books = useBookPage("", true, initialPage);
  if (books.isPending) return <p role="status">Loading your library...</p>;
  if (books.isError) return <Failure error={books.error} retry={() => void books.refetch()} />;
  const items = books.data.pages.flatMap(page => page.items);
  if (!items.length) return <section className="empty-shelf">
    <h2>No books yet.</h2>
    <p>Find a title and we will look for audio and ebook editions.</p>
    <Link className="button" href="/add">Explore the catalog</Link>
  </section>;
  return <>
    <div className="book-grid">
      {items.map(book => <BookCard key={book.id} book={book} claim={claim} />)}
    </div>
    {books.hasNextPage && <div className="load-more">
      <button disabled={books.isFetchingNextPage} onClick={() => void books.fetchNextPage()}>
        {books.isFetchingNextPage ? "Loading..." : "Load more"}
      </button>
    </div>}
  </>;
}

export function useAddBook() {
  const trpc = useTRPC();
  const cache = useQueryClient();
  return useMutation(
    trpc.library.create.mutationOptions({
      onSuccess: (result) => {
        void cache.invalidateQueries({ queryKey: trpc.library.pathKey() });
        void cache.invalidateQueries({ queryKey: trpc.requests.list.pathKey() });
        void cache.invalidateQueries({ queryKey: trpc.openlibrary.search.pathKey() });
        if (result.book) navigate(`/book/${result.book.id}`);
      },
    }),
  );
}

export function bookCoverSources({ coverId, coverEditionKey }: Pick<Candidate, "coverId" | "coverEditionKey">) {
  const base = "https://covers.openlibrary.org/b";
  return [
    ...(coverId ? [`${base}/id/${coverId}-M.jpg?default=false`] : []),
    ...(coverEditionKey ? [`${base}/olid/${coverEditionKey}-M.jpg?default=false`] : []),
  ];
}

export function ResultArtwork({ sources, fallback, className }: {
  sources: readonly string[];
  fallback: string;
  className: string;
}) {
  const [failed, setFailed] = useState<ReadonlySet<string>>(() => new Set());
  const url = sources.find(source => !failed.has(source));
  const reject = (source: string) => setFailed(known => new Set([...known, source]));
  return <div className={className} aria-hidden="true">
    {url ? <img key={url} src={url} alt="" loading="lazy" decoding="async"
      onError={() => reject(url)}
      onLoad={event => { if (event.currentTarget.naturalWidth <= 1) reject(url); }} /> : <span>{fallback}</span>}
  </div>;
}

export function AddCandidate({ candidate }: { candidate: Candidate }) {
  const add = useAddBook();
  return (
    <article className="catalog-result">
      <ResultArtwork className="catalog-spine" sources={bookCoverSources(candidate)} fallback={candidate.title.slice(0, 1)} />
      <div>
        <span className="eyebrow">
          {candidate.publishedAt?.slice(0, 4) || "Open Library"}
        </span>
        <h2>{candidate.title}</h2>
        <p>{candidate.author}</p>
        {candidate.series.map((series) => (
          <Link
            className="series-link"
            key={`${series.key}:${series.name}`}
            href={seriesHref(series)}
          >
            {series.name}
            {series.position ? ` · ${series.position}` : ""}
          </Link>
        ))}
        {add.isError && <Failure error={add.error} />}
        {add.isSuccess && !add.data.book && (
          <p role="status">
            Added. Acquisition is queued.{" "}
            <Link href="/library">Open library</Link>
          </p>
        )}
      </div>
      {candidate.libraryBookId ? <Link className="button secondary" href={`/book/${candidate.libraryBookId}`}>Open book</Link> : <button
        disabled={add.isPending || add.isSuccess}
        onClick={() => add.mutate({ openLibraryKey: candidate.openLibraryKey })}
      >
        {add.isPending
          ? "Adding..."
          : add.isSuccess
            ? "Added"
            : "Add to library"}
      </button>}
    </article>
  );
}

export function seriesHref(series: { key: string | null; name: string }) {
  const params = new URLSearchParams({ name: series.name });
  if (series.key) params.set("key", series.key);
  return `/series?${params}`;
}

export function BookCollection({ kind }: { kind: "series" | "author" }) {
  const trpc = useTRPC();
  const route = useLocation();
  const params = new URLSearchParams(route.split("?")[1]);
  const name = params.get("name") ?? "";
  const series = useQuery(
    trpc.library.series.queryOptions(
      {
        seriesKey: params.get("key") ?? undefined,
        seriesName: name,
        limit: 100,
      },
      { enabled: kind === "series" && Boolean(name || params.get("key")) },
    ),
  );
  const author = useQuery(
    trpc.library.author.queryOptions(
      { authorName: name, limit: 100 },
      { enabled: kind === "author" && Boolean(name) },
    ),
  );
  const result = kind === "series" ? series : author;
  const localKeys = new Set(
    result.data?.libraryBooks.map((book) => book.identifiers.openlibrary),
  );
  return (
    <>
      <Link className="back" href="/library">
        Back to library
      </Link>
      <h1>{name || params.get("key") || "Choose a collection"}</h1>
      {result.isPending && <p role="status">Finding books...</p>}
      {result.isError && (
        <Failure error={result.error} retry={() => void result.refetch()} />
      )}
      {result.data && (
        <>
          <h2 className="editorial-heading">In your library</h2>
          {result.data.libraryBooks.length ? (
            <div className="book-grid">
              {result.data.libraryBooks.map((book) => (
                <BookCard key={book.id} book={book} />
              ))}
            </div>
          ) : (
            <p>No books in your library yet.</p>
          )}
          <h2 className="editorial-heading">Explore the collection</h2>
          {result.data.openLibraryBooks
            .filter((book) => !localKeys.has(book.openLibraryKey))
            .map((candidate) => (
              <AddCandidate
                key={candidate.openLibraryKey}
                candidate={candidate}
              />
            ))}
          {!result.data.openLibraryBooks.length && (
            <p>No additional catalog matches found.</p>
          )}
        </>
      )}
    </>
  );
}
