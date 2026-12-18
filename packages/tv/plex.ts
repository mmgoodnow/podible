import { airedNumber, type NumberedEpisode } from "./episodes";

type Coordinate = { season: number; episode: number };

export function tvdbAiredNumber(episode: NumberedEpisode): Coordinate {
  const number = airedNumber(episode);
  if (!number || number.season === null || number.episode === null)
    throw new Error("A verified TVDB aired mapping is required for this Plex view");
  return { season: number.season, episode: number.episode };
}

export function tvLink(
  entry: { title: string; year?: number | null; tvdbId?: number | null },
  targetId: number,
  versionId: number,
  coordinates: readonly Coordinate[],
  extension: string,
): string {
  if (!entry.tvdbId) throw new Error("Plex TV publication needs an explicit TVDB series identity");
  const title = entry.title
    .normalize("NFC")
    .replace(/[<>:"/\\|?*\x00-\x1f]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 90) || "Series";
  const folder = `${title}${entry.year ? ` (${entry.year})` : ""} {tvdb-${entry.tvdbId}}`;
  const first = coordinates[0];
  if (!first || coordinates.some((coordinate, index) =>
    coordinate.season !== first.season || coordinate.episode !== first.episode + index))
    throw new Error("A multi-episode Plex file requires contiguous provider episodes in one season");
  const season = String(first.season).padStart(2, "0");
  const code = `S${season}E${String(first.episode).padStart(2, "0")}` +
    (coordinates.length > 1 ? `-E${String(coordinates.at(-1)!.episode).padStart(2, "0")}` : "");
  return `${folder}/Season ${season}/${title} - ${code} - t${targetId}v${versionId}${extension}`;
}
