import type { publicationViewRows } from "../db/lifecycle/video-links";
import { isVideoExtension } from "@podible/video/containers";
import type { PublishedViewEntry } from "./library-view";
import path from "node:path";
import { withKeyedMutex } from "../runtime/keyed-mutex";

export function withPublicationLock<T>(root: string, action: () => Promise<T>): Promise<T> {
  return withKeyedMutex({ kind: "publication", key: path.resolve(root) }, action);
}

export type ViewRoots = { contentRoot:string; viewRoot:string; serverViewRoot:string };

export function contentFile(root:string, file:string) {
  const extension = path.extname(file).toLowerCase();
  if (!isVideoExtension(extension)) throw new Error("Unsupported video container");
  const contentPath = path.resolve(root,file);
  if (!contentPath.startsWith(path.resolve(root) + path.sep)) throw new Error("Content file escapes root");
  return {extension,contentPath};
}

type VideoView = {publicationViewRows(targetId?:number,includeStaged?:boolean):ReturnType<typeof publicationViewRows>};

export function videoViewEntries(repo:VideoView,roots:ViewRoots,
  scope?:{targetId:number;includeStaged:boolean}):PublishedViewEntry[] {
  return resolveVideoLinks(repo.publicationViewRows(scope?.targetId,scope?.includeStaged),roots);
}

export function resolveVideoLinks(rows:ReturnType<typeof publicationViewRows>,roots:ViewRoots):PublishedViewEntry[] {
  return rows.map(({content,output,...entry})=>{
    const {contentPath}=contentFile(roots.contentRoot,content);
    if (output && (output.object!==contentPath || output.link!==path.join(roots.viewRoot,entry.relativePath) ||
        output.serverPath!==path.posix.join(roots.serverViewRoot,entry.relativePath)))
      throw Error("Changed playback link receipt");
    return {...entry,contentPath};
  });
}
