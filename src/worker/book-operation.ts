import { acquisitionSubject, resume } from "@podible/engine/acquisition";
import { bookInputs, type AcquirePayload, type PublicationTask, publishSelected } from "./acquire";
import type { Intent, SelectionGrant } from "./acquisition-types";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { bookSettlement, type Pending, type Settlement } from "./book-registration";
import { readProgress, type Acquisition, type ProgressTask } from "./book-progress";

type Request = Pick<Acquisition,"id"|"book_id"|"media"> & {payload:AcquirePayload};
type AcquisitionTask = SelectionGrant & Parameters<typeof bookInputs>[0] & {progress:ProgressTask};

export function bookFacts(ctx: AcquisitionTask | Settlement | PublicationTask | {completed:true},
  input: (Acquisition & Request) | Request | Pending | null):Intent|null {
  if (!input) return null;
  if ("identity" in input && "bind" in ctx)
    return {intent:"settle",check:bookSettlement(ctx,input)};
  if ("state" in input && "progress" in ctx) {
    const {progress, rankings, ...acquire} = ctx;
    return bookInputs(acquire,input,readProgress(progress, input, rankings));
  }
  if ("payload" in input && "selected" in ctx)
    return publishSelected(ctx,input);
  throw Error("Book request changed");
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
