import { expect, test } from "bun:test";
import { assertWorkflowBoundary, currentEffects, effectCheckpoint, effectPhase, runEffectId, executionDiagnostics, withExecutionEffects } from "../../src/runtime/execution-effects";

const input = { jobId: 1, runId: "fixture", stepName: "work", signal: new AbortController().signal };
test("effect scope rejects workflow nesting, propagates cancellation, and clears after exit", async () => {
  assertWorkflowBoundary();
  await withExecutionEffects(input, async () => {
    expect(() => assertWorkflowBoundary()).toThrow("outside effect handlers");
    expect(currentEffects()?.signal.aborted).toBe(false);
    effectCheckpoint();
  });
  expect(currentEffects()).toBeUndefined(); expect(executionDiagnostics()).toEqual([]);
});

test("named effects survive checkpoint changes but distinguish siblings and runs", async () => {
  const get = (scope = input) => withExecutionEffects(scope, async () => [runEffectId(["use", 0]), runEffectId(["use", 1])]);
  const first = await get();
  expect(first).toEqual(await get());
  expect(first).toEqual(await get({ ...input, stepName: "bind" }));
  expect(first[0]).not.toBe(first[1]);
  expect(first[0]).not.toBe((await get({ ...input, runId: "replacement" }))[0]);
  expect(runEffectId(["outside"])).toBeUndefined();
});

test("deadline aborts cooperatively without settling a still-running callback", async () => {
  let release!: () => void, exited = false;
  const hold = new Promise<void>(resolve => { release = resolve; });
  const pending = withExecutionEffects({ ...input, timeoutMs: 5 }, async () => { await hold; exited = true; });
  const caught = pending.catch(error => error);
  await Bun.sleep(15);
  expect(exited).toBe(false);
  expect(executionDiagnostics()[0]?.aborted).toBe(true);
  release(); expect((await caught).name).toBe("StepDeadlineError");
  expect(executionDiagnostics()).toEqual([]);
});

test("watchdog distinguishes checkpoints from lease heartbeats and never releases active effects", async () => {
  await withExecutionEffects(input, async () => {
    const first = executionDiagnostics()[0]!;
    expect(executionDiagnostics(first.progressAt + 11, 10)[0]?.stalled).toBe(true);
    expect(currentEffects()?.signal.aborted).toBe(false);
    effectCheckpoint();
    expect(executionDiagnostics()[0]?.stalled).toBe(false);
  });
  expect(executionDiagnostics()).toEqual([]);
});

test("phase diagnostics retain bounded completed intervals and isolate snapshots", async () => {
  await withExecutionEffects(input, async () => {
    effectPhase("publication:mutex-wait");
    const snapshot = executionDiagnostics()[0]!;
    effectPhase("publication:reconcile");
    const phases = executionDiagnostics()[0]!.phases;
    expect(phases[0]?.finishedAt).toBeNumber();
    expect(phases[1]?.name).toBe("publication:reconcile");
    expect(snapshot.phases[0]?.finishedAt).toBeUndefined();
    for (let index = 0; index < 20; index++) effectPhase(`phase:${index}`);
    expect(executionDiagnostics()[0]!.phases).toHaveLength(12);
    expect(() => effectPhase("https://secret.example/token")).toThrow("Invalid execution phase");
  });
  expect(executionDiagnostics()).toEqual([]);
});
