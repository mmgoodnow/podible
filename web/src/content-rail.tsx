import { useEffect, useId, useRef, useState, type ReactNode } from "react";
import { Link } from "./router";
import "./content-rail.css";

type RailLink = { href: string; label: string };
export function ContentRail({ title, children, more, variant, loading = false }: {
  title: string; children: ReactNode; more?: RailLink | RailLink[]; variant?: "requests" | "cast" | "upcoming"; loading?: boolean;
}) {
  const id = useId(), track = useRef<HTMLDivElement>(null);
  const [edges, setEdges] = useState({ left: false, right: false });
  useEffect(() => {
    const el = track.current; if (!el) return;
    const update = () => {
      const left = el.scrollLeft > 3, right = el.scrollWidth - el.clientWidth - el.scrollLeft > 3;
      setEdges(old => old.left === left && old.right === right ? old : { left, right });
    };
    update();
    el.addEventListener("scroll", update, { passive: true });
    const observer = new ResizeObserver(update); observer.observe(el);
    return () => { observer.disconnect(); el.removeEventListener("scroll", update); };
  }, [children]);
  function scroll(direction: number) {
    const el = track.current;
    if (el) el.scrollBy({ left: direction * Math.max(180, el.clientWidth * .8), behavior: "auto" });
  }
  return <section className={variant ? `content-rail content-rail--${variant}` : "content-rail"} aria-labelledby={id} aria-busy={loading || undefined}>
    <div className="content-rail__heading"><h2 id={id}>{title}</h2>
      <div className="content-rail__actions">{(more ? Array.isArray(more) ? more : [more] : []).map(link => <Link key={link.href} href={link.href}>{link.label}</Link>)}
        {!loading && (edges.left || edges.right) && (["left", "right"] as const).map(side =>
          <button type="button" key={side} className="secondary" disabled={!edges[side]} aria-label={`Scroll ${title} ${side}`} onClick={() => scroll(side === "left" ? -1 : 1)}>
            <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true"><path d={side === "left" ? "M10 3 5 8l5 5" : "m6 3 5 5-5 5"}/></svg>
          </button>)}
      </div>
    </div>
    <div className="content-rail__track" ref={track} tabIndex={loading ? undefined : 0} role="group" aria-label={`${title} cards`} onKeyDown={event => {
      if (event.target !== event.currentTarget) return;
      if (event.key === "ArrowLeft" || event.key === "ArrowRight") { event.preventDefault(); scroll(event.key === "ArrowLeft" ? -1 : 1); }
      if (event.key === "Home" || event.key === "End") { event.preventDefault(); event.currentTarget.scrollLeft = event.key === "Home" ? 0 : event.currentTarget.scrollWidth; }
    }}>{children}</div>
  </section>;
}

export function BookJacket({ title, author, url }: { title: string; author: string; url?: string | null }) {
  const [failed, setFailed] = useState<string | null>(null);
  if (url && url !== failed) return <img src={url} width="300" height="450" loading="lazy" alt={`${title} book cover`} onError={() => setFailed(url)} />;
  return <div className="cloth-cover" data-color={(title.length + author.length) % 3} role="img" aria-label={`No cover available for ${title}`}>
    <strong>{title}</strong>
    <svg viewBox="0 0 100 100" fill="none" stroke="currentColor" aria-hidden="true">
      {[0, 30, 60, 90, 120, 150].map(angle => <ellipse key={angle} cx="50" cy="50" rx="21" ry="45" transform={`rotate(${angle} 50 50)`} />)}
      <path d="M50 35Q52 48 65 50Q52 52 50 65Q48 52 35 50Q48 48 50 35Z" fill="currentColor" />
    </svg>
    <span>{author}</span>
  </div>;
}

export function RailBook({ book }: { book: { id: number; title: string; author: string; posterUrl: string | null } }) {
  return <Link className="rail-book" href={`/book/${book.id}`}>
    <div className="rail-book__cover"><BookJacket title={book.title} author={book.author} url={book.posterUrl} /></div>
    <h3 title={book.title}>{book.title}</h3><p>{book.author}</p>
  </Link>;
}
