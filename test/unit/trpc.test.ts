import { expect, expectTypeOf, test } from "bun:test";
import type { inferRouterInputs, inferRouterOutputs } from "@trpc/server";
import type { z } from "zod";
import { notificationsRouter } from "../../src/rpc/notifications-router";
import { appRouter, type AppRouter } from "../../src/trpc";

test("web forwards preserve method types, narrower inputs and explicit exposure", () => {
  type Inputs = inferRouterInputs<AppRouter>;
  type Outputs = inferRouterOutputs<AppRouter>;
  const { watchStatus, setWatch } = notificationsRouter.routes;
  expectTypeOf<Inputs["notifications"]["watchStatus"]>().toEqualTypeOf<z.input<typeof watchStatus.paramsSchema>>();
  expectTypeOf<Outputs["notifications"]["setWatch"]>().toEqualTypeOf<z.output<typeof setWatch.resultSchema>>();
  expectTypeOf<Inputs["library"]["list"]>().toEqualTypeOf<{ limit?: number; q?: string; cursor?: number }>();

  expect(appRouter.notifications.watchStatus._def.type).toBe("query");
  expect(appRouter.notifications.setWatch._def.type).toBe("mutation");
  expect(appRouter).not.toHaveProperty("items");
});
