export function movieLink(
  movie: { title: string; year?: number | null; tmdbId: number },
  targetId: number,
  versionId: number,
  index: number,
  extension: string,
): string {
  const title = movie.title
    .normalize("NFC")
    .replace(/[<>:"/\\|?*\x00-\x1f]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 100) || "Movie";
  const folder = `${title}${movie.year ? ` (${movie.year})` : ""} {tmdb-${movie.tmdbId}}`;
  const part = index ? ` - pt${index + 1}` : "";
  return `${folder}/${title} - t${targetId}v${versionId}${part}${extension}`;
}
