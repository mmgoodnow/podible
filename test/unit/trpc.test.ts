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
  type BookList = { limit?: number; q?: string; cursor?: number };
  type FamilyList = { family: string; limit?: number; cursor?: number };
  type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
  expectTypeOf<Same<Inputs["library"]["list"], BookList | FamilyList>>().toEqualTypeOf<true>();
  expectTypeOf<Same<Inputs["requests"]["list"], Record<string, never> | FamilyList>>().toEqualTypeOf<true>();

  expect(appRouter.notifications.watchStatus._def.type).toBe("query");
  expect(appRouter.notifications.setWatch._def.type).toBe("mutation");
  expect(appRouter).not.toHaveProperty("items");
});
