import { expect, test } from "bun:test";
import { scheduleObservation, type TransferObservation } from "@podible/engine/observation";

const idle: TransferObservation = {
  state:"inactive", complete:false, bytesDone:12, downloadBytesPerSecond:0,
  observedAt:new Date(10_000).toISOString(),
};
const done = {...idle,state:"seeding" as const,complete:true};
const stale = {progress:{lastBytes:12,progressedAt:0,startedAt:0,awaitingStart:true},offline:false};
const options = {assertActive() {},stallMs:1000};

test("missing members take precedence over stalls and identify the last absent part", async () => {
  expect(await scheduleObservation([null,idle,null],[undefined,stale,undefined],options))
    .toEqual({kind:"missing-transfer",index:2});
});

test("sibling progress cannot renew a stalled member or authorize a partial restart", async () => {
  const rows = [{...idle,bytesDone:13},idle];
  const resumed:number[] = [];
  const resume = async (index:number) => resumed.push(index);
  expect(await scheduleObservation(rows,[stale,stale],{...options,resume}))
    .toEqual({kind:"stalled",index:1});
  let checks = 0;
  const offline = await scheduleObservation(rows,[stale,stale],{
    ...options,resume,online:async () => { checks++; return false; },
  });
  expect(checks).toBe(1);
  expect(offline).toMatchObject({kind:"wait",delay:60_000,saved:[{offline:true},{offline:true}]});
  expect(resumed).toEqual([]);
});

test("a settled group still needs the writer seal and a live lease", async () => {
  const pending = await scheduleObservation([done,done],[undefined,undefined],{
    ...options,readyForInspection:async () => false,
  });
  expect(pending).toMatchObject({kind:"wait",delay:1000});
  let active = true;
  await expect(scheduleObservation([done],[undefined],{
    readyForInspection:async () => { active = false; return true; },
    assertActive() { if (!active) throw new Error("Lost lease"); },
  })).rejects.toThrow("Lost lease");
});
