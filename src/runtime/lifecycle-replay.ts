import { apply } from "@podible/engine/step";
import type { Decision } from "@podible/engine/values/engine";
import type { EngineRow } from "@podible/lifecycle/engine-journal";
import { receive, type Session } from "./lifecycle-session";

// Offline replay for diagnostics and the one-time installation upgrade.
// Never evaluate historical policy or execute an instruction.
export function restore(id:string, rows:EngineRow[], prior?:Session):Session {
  let frame=prior;
  for (const row of rows) {
    frame=receive(id,row,frame);
    if (row.decision) {
      const last:Decision=JSON.parse(row.decision);
      frame={...frame,last,state:apply(frame.state,last)};
    }
  }
  if (!frame) throw Error("Empty engine journal");
  return frame;
}
