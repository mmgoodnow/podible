type Title = { kind: "movie" | "tv"; tmdbId: number };
type Status = "unavailable" | "eligible" | "watching";

export function watchStatus(d: { status(title: Title): Status }, title: Title) {
  return { status: d.status(title) };
}

export function setWatch(d: { set(title: Title, enabled: boolean): Status }, { enabled, ...title }: Title & { enabled: boolean }) {
  return { status: d.set(title, enabled) };
}
