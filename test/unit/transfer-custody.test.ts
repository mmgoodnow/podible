import { expect, test } from "bun:test";
import { registrationCustody } from "@podible/engine/parts";
import { observeTransfers } from "@podible/engine/observation";

test("a selection is not an add receipt and a reservation is not proof of a live writer", () => {
  const empty = {recorded:false,held:false,pin:undefined};
  expect(registrationCustody({...empty,pin:"selection"})).toMatchObject({
    inspect:true,createDirectory:true,requireHold:false,
  });
  expect(registrationCustody({...empty,pin:"dispatch"})).toMatchObject({
    inspect:true,createDirectory:false,requireHold:true,
  });
  expect(registrationCustody({...empty,recorded:true})).toMatchObject({inspect:true,mustExist:true});
  const reservation = {prior:true,sameOwner:true,shared:false,consumers:0};
  expect(registrationCustody({...empty,recorded:true,reservation})).toMatchObject({
    inspect:true,mustExist:false,protectBeforeRead:true,requireHold:true,
  });
  expect(registrationCustody({...empty,recorded:true,reservation:{...reservation,sameOwner:false}}))
    .toMatchObject({mustExist:true,protectBeforeRead:false});
  expect(() => registrationCustody({...empty,reservation})).toThrow("Missing reserved transfer");
});

test("a membership review subscribes before reading and cannot seal a vanished writer", async () => {
  const events:string[] = [];
  const complete = {state:"seeding" as const, complete:true, bytesDone:12, downloadBytesPerSecond:0,
    observedAt:new Date(10_000).toISOString()};
  let present = true;
  const result = await observeTransfers({
    parts:["part"],assertActive() {},validate() {},
    wait:{subscribe() { events.push("subscribe"); return [undefined]; },park() { throw Error("Unexpected wait"); }},
    async read() { events.push("read"); return [present ? complete : null]; },
    async qualify() { events.push("review"); present = false; return undefined; },
    record() { events.push("record"); },
    async seal() { events.push("seal"); },
  });
  expect(result).toEqual({kind:"missing-transfer",part:"part",seen:null});
  expect(events).toEqual(["subscribe","read","review","read"]);
});
