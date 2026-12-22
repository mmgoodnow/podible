import { acquisitionSubject, resume } from "@podible/engine/acquisition";
import type { SelectionGrant } from "./acquisition-types";
import { bookSelection, selectedBook, type PublicationTask } from "./book-selection";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { bookSettlement, type Pending, type Settlement } from "./book-registration";
import { readProgress, type Acquisition, type ProgressTask } from "./book-progress";

type Request = Parameters<typeof bookSelection>[1];
export type BookTask = (SelectionGrant & Parameters<typeof bookSelection>[0] & {progress:ProgressTask}) |
  Settlement | PublicationTask | {completed:true};
export type BookInput = (Acquisition & Request) | Request | Pending | null;

export function bookRequest(task:BookTask, input:BookInput) {
  if ("completed" in task) return null;
  if (!input) throw Error("Missing book request");
  if ("identity" in input && "bind" in task) return {intent:"settle" as const,check:bookSettlement(task,input)};
  if ("payload" in input && "selected" in task) return {inventory:selectedBook(task,input)};
  if (!("state" in input && "progress" in task)) throw Error("Book acquisition changed");
  return bookSelection(task,input,readProgress(task.progress,input,task.rankings));
}

export function bookImport(ctx:Pick<PublicationTask,"family"|"scope"> & {
  rejection:Parameters<typeof bookRecovery>[0];files:Parameters<typeof bookImportStages>[0]},
  {id,release,payload}:Pick<BookSource,"release"|"payload"> & {id:number}) {
  const {recovery,terminal} = bookRecovery(ctx.rejection,release,payload);
  return resume({release,payload},{
    ...acquisitionSubject(ctx.family,release.book_id,[release.media_type],ctx.scope(),ctx.files.active),
    recovery,
    ...bookImportStages(ctx.files,{id,type:"import"}),
  },terminal);
}
