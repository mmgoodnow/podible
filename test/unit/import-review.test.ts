import { expect, test } from "bun:test";
import { advance, RejectedRelease } from "@podible/engine/acquisition";

function inspection(initial: "optional" | "required" | "none", selected: number | null) {
  const events: string[] = [];
  const run = () => advance({
    stage:"inspect", source:1,
    ports:{
      items:["item"], assertActive() {},
      async inspect(source:number) { return source; },
      fileReview:{
        policy:() => ({initial,onInvalid:true}),
        async select(_:number, failure?:RejectedRelease) {
          events.push(failure?.reason ?? "initial");
          return selected;
        },
      },
      async claim(file:number) {
        events.push("claim:" + file);
        return file === 3 ? file : new RejectedRelease("invalid-files","release");
      },
      async publish(file:number) { events.push("publish:" + file); return "done" as const; },
      recovery:{
        substitution:"fixed", transaction: decide => decide(),
        record(reason, action) { events.push("reject:" + reason.reason); return action; },
      },
    },
  });
  return {events,run};
}

test("an invalid inventory gets one review and publishes only the reviewed claim", async () => {
  const {events,run} = inspection("none",3);
  await run();
  expect(events).toEqual(["claim:1","invalid-files","claim:3","publish:3"]);
});

test("invalid reviewed files cannot trigger another selection", async () => {
  const {events,run} = inspection("optional",2);
  await run();
  expect(events).toEqual(["initial","claim:2","reject:invalid-files"]);
});

test("required review cannot fall through to inventory", async () => {
  const {events,run} = inspection("required",null);
  await expect(run()).rejects.toThrow("Missing required file selection");
  expect(events).toEqual(["initial"]);
});
