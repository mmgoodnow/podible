import { isExecutionInterruption } from "../runtime/execution-control";

import type { WorkerContext } from "../worker/context";

export type ChapterExecutionContext = Pick<WorkerContext, "assertOperationActive"> & {
  decisions?: {
    get(name: string): unknown;
    save(name: string, value: unknown): void;
  };
};

export function assertChapterActive(ctx: ChapterExecutionContext) {
  ctx.assertOperationActive?.();
}

export function rethrowChapterExecutionError(ctx: ChapterExecutionContext, error: unknown): void {
  assertChapterActive(ctx);
  if (isExecutionInterruption(error)) throw error;
}

export async function chapterArtifactStep<T>(ctx: ChapterExecutionContext, name: string, handler: () => Promise<T>,
  schema: { parse(value: unknown): T }): Promise<T> {
  assertChapterActive(ctx);
  if (ctx.decisions) {
    const saved = ctx.decisions.get(name);
    if (saved !== undefined) return schema.parse(saved);
    const result = schema.parse(await handler());
    assertChapterActive(ctx);
    ctx.decisions.save(name, result);
    return result;
  }
  const result = await handler();
  assertChapterActive(ctx);
  return result;
}
