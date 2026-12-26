import path from "node:path";

export function movieRoots(root: string, serverViewRoot: string) {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot))
    throw new Error("Movie roots must be absolute paths");
  return {
    contentRoot: path.join(root, "objects"),
    viewRoot: path.join(root, "views", "plex", "movies"),
    serverViewRoot,
  };
}
