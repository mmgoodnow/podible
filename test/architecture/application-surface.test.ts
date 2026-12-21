import type { TRPCRouterRecord } from "@trpc/server";
import { expect, test } from "bun:test";
import { z } from "zod";
import { openDatabase } from "../../src/db";
import { JOB_TYPES } from "../../src/job-types";
import { BooksRepo } from "../../src/repo";
import { handleRpcMethod } from "../../src/rpc";
import { createRpcDispatcher } from "../../src/runtime/rpc/dispatch";
import { appRouter } from "../../src/trpc";
import baseline from "./application-surface.json";

const help = z.object({
  result: z.object({
    methods: z.array(z.object({
      name: z.string(),
      auth: z.enum(["public", "user", "admin"]),
      readOnly: z.boolean(),
    })),
  }),
});

// Keep access and operation type on the same diff line as the affected name.
function expand(protocol: string, groups: Record<string, string[]>) {
  return Object.entries(groups).flatMap(([group, names]) =>
    names.map(name => `${protocol} ${name}: ${group}`),
  );
}

// Scope at 520b5ff3, not proof of the implementation behind these entry points.
test("Application scope preserves RPC access, tRPC procedures and durable jobs", async () => {
  const db = openDatabase(":memory:");
  const forRequest = createRpcDispatcher(new BooksRepo(db), { startTime: Date.now() });
  db.close(); // Public help should not need a store.
  const response = await handleRpcMethod("help", {}, forRequest(new Request("http://localhost/rpc/help")));
  const payload = await response.json();
  expect(payload).not.toHaveProperty("error");
  const { methods } = help.parse(payload).result;
  const rpc = methods.map(({ name, auth, readOnly }) =>
    `RPC ${name}: ${auth} ${readOnly ? "readOnly" : "write"}`,
  );

  expect(Object.keys(appRouter._def.lazy), "Load lazy routers before measuring scope").toEqual([]);
  const procedures: TRPCRouterRecord = appRouter._def.procedures;
  const trpc = Object.entries(procedures).map(([name, procedure]) => {
    if (typeof procedure !== "function") throw new Error(`Expected a registered procedure at ${name}`);
    return `tRPC ${name}: ${procedure._def.type}`;
  });

  const expected = [
    ...expand("RPC", baseline.rpc),
    ...expand("tRPC", baseline.trpc),
    ...baseline.jobs.map(name => `job ${name}`),
  ];
  const actual = [...rpc, ...trpc, ...JOB_TYPES.map(name => `job ${name}`)];
  expect(
    actual.sort(),
    "Review scope and access changes before updating test/architecture/application-surface.json",
  ).toEqual(expected.sort());
});
