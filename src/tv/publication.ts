import path from "node:path";
import type { ViewRoots } from "../media/publication";
import type { TvEntry, TvEpisode } from "./types";

export { videoViewEntries as tvViewEntries } from "../media/publication";
export type TvPublishedFile = { serverPath: string; episodes: TvEpisode[] };
export interface TvLibrary {
  scan(): Promise<void>;
  verify(entry: TvEntry, files: TvPublishedFile[]): Promise<boolean>;
}
export function tvRoots(root: string, serverViewRoot: string): ViewRoots {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot)) throw new Error("TV roots must be absolute");
  return { contentRoot: path.join(root, "objects"), viewRoot: path.join(root, "views", "plex", "tv"), serverViewRoot };
}
