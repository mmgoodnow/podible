import { isVideoExtension } from "@podible/video/containers";
import { reconcileLibraryView, type PublishedViewEntry } from "./library-view";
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

export function reconcileView(roots:ViewRoots, entries:()=>PublishedViewEntry[], assertActive:()=>void = () => {}) {
  return withPublicationLock(roots.viewRoot, () => {
    assertActive();
    return reconcileLibraryView({...roots,entries:entries(),assertActive,onLinkApplied:assertActive});
  });
}
