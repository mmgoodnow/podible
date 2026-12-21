import type { MovieRequestView } from "../movies/contracts";

// Publication belongs to the work. Fulfillment and management belong to
// the viewer's exact selections, not to the first playable sibling.
export function viewerState(playable: boolean, wantedByMe: boolean, fulfilled = playable) {
  return {
    playable, wantedByMe,
    outstanding: wantedByMe && !fulfilled,
    canRequest: !playable && !wantedByMe,
    canWithdraw: wantedByMe,
    canReport: playable || wantedByMe,
  };
}

export function movieViewer(published: boolean, requests: MovieRequestView[]) {
  const mine = requests.filter(r => r.state !== "withdrawn");
  const pending = mine.find(r => !r.available);
  return {
    ...viewerState(published || mine.some(r => r.available), mine.length > 0, !pending),
    tracked: mine.length ? mine : requests.slice(0, 1),
    primary: pending ?? mine.find(r => r.upgrading) ?? mine[0],
  };
}

export function movieActions(request: MovieRequestView) {
  const state = viewerState(request.available, request.state !== "withdrawn");
  const working = request.state === "queued" || request.state === "running" || request.upgrading;
  return {
    ...state, working,
    canRetry: request.state === "blocked",
    canUpgrade: state.playable && state.wantedByMe,
    canSelect: state.wantedByMe && !working,
  };
}

export function bookViewer(playback: { audio: unknown; ebook: unknown }, mine: boolean) {
  const formats = (["audio", "ebook"] as const).map(kind => ({
    kind, label: kind === "audio" ? "Audio" : "Ebook", ...viewerState(Boolean(playback[kind]), mine),
  }));
  return {
    ...viewerState(formats.some(f => f.playable), mine, formats.every(f => f.playable)),
    formats,
    canRequest: formats.some(f => f.canRequest),
  };
}

type Season = { seasonNumber: number; episodeCount: number; requestable: boolean };
type Coverage = { number: number; available: number; requested: boolean };

export function seasonChoices<S extends Season>(seasons: S[], coverage: Coverage[]) {
  const states = new Map(coverage.map(s => [s.number, s]));
  return seasons.filter(s => s.seasonNumber > 0).map(s => {
    const state = states.get(s.seasonNumber);
    const available = state?.available ?? 0;
    const viewer = viewerState(available === s.episodeCount && available > 0, state?.requested ?? false);
    return { ...s, ...viewer, available, canRequest: s.requestable && viewer.canRequest };
  });
}

export function coverage(items: { state: string }[]) {
  return {
    requestedEpisodes: items.length,
    availableEpisodes: items.filter(item => item.state === "ready").length,
    futureEpisodes: items.filter(item => item.state === "upcoming").length,
  };
}

type TvClaim = {
  episodeStates: { id: number; state: string }[];
  intentionallyAbsent: boolean;
  seasonNumbers: number[];
};

export function tvViewer(published: number, mine: TvClaim[]) {
  const episodes = new Map<number, TvClaim["episodeStates"][number]>();
  for (const request of mine) {
    for (const item of request.episodeStates) {
      if (!episodes.has(item.id) || item.state === "ready") episodes.set(item.id, item);
    }
  }
  const counts = coverage([...episodes.values()]);
  const intentionallyAbsent = mine.length > 0 && mine.every(r => r.intentionallyAbsent);
  const fulfilled = !mine.some(r => r.intentionallyAbsent || r.episodeStates.some(item => item.state !== "ready"));
  return {
    ...viewerState(published > 0 || counts.availableEpisodes > 0, mine.length > 0, fulfilled),
    ...counts, intentionallyAbsent,
    seasonNumbers: [...new Set(mine.flatMap(r => r.seasonNumbers))].sort((a, b) => a - b),
  };
}

// A work appears once even when the viewer requested several policies or
// overlapping seasons. Never substitute shared coverage for the viewer's own.
export function works<P, R>(published: P[], requests: R[], work: (row: P) => number, target: (row: R) => number) {
  const rows = new Map<number, { publication?: P; mine: R[] }>();
  for (const publication of published) rows.set(work(publication), { publication, mine: [] });
  for (const request of requests) {
    const id = target(request);
    const row = rows.get(id);
    if (row) row.mine.push(request);
    else rows.set(id, { mine: [request] });
  }
  return [...rows.values()];
}
