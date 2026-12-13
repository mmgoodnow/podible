import type { inspectMetainfo } from "../media/metainfo";
import { playableVideoMember } from "@podible/video/containers";

/** TV imports exact metainfo members; archive extraction is not supported. */
export function tvMetainfoBlockers(metadata: Pick<ReturnType<typeof inspectMetainfo>, "files">): string[] {
  return metadata.files.some(file => file.size > 0 && playableVideoMember(file.path)) ? [] : ["no-playable-video"];
}
