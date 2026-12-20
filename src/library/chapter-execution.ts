import { assertActive, type Lease } from "@podible/application/capabilities";
import { isExecutionInterruption } from "../runtime/execution-control";

export type ChapterExecutionContext = Lease & {
  decisions?: {
    get(name: string): unknown;
    save(name: string, value: unknown): void;
  };
};

export function rethrowChapterExecutionError(ctx: ChapterExecutionContext, error: unknown): void {
  assertActive(ctx);
  if (isExecutionInterruption(error)) throw error;
}

export async function chapterArtifactStep<T>(ctx: ChapterExecutionContext, name: string, handler: () => Promise<T>,
  schema: { parse(value: unknown): T }): Promise<T> {
  assertActive(ctx);
  if (ctx.decisions) {
    const saved = ctx.decisions.get(name);
    if (saved !== undefined) return schema.parse(saved);
    const result = schema.parse(await handler());
    assertActive(ctx);
    ctx.decisions.save(name, result);
    return result;
  }
  const result = await handler();
  assertActive(ctx);
  return result;
}
