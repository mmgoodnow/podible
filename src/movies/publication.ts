import type { Movie } from "./types";

export { videoViewEntries as movieViewEntries } from "../media/publication";
export interface MovieLibrary {
  scan(paths?: string[]): Promise<void>;
  verify(movie: Movie, serverVisiblePaths: string[]): Promise<boolean>;
}
