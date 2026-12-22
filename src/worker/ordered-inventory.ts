import { DestinationPending } from "@podible/engine/activation";
import type { ItemScope } from "@podible/engine/item";
import type { ReleaseChoice } from "@podible/application/item-command";
import type { ItemRetirement } from "../media/torrent-retirement-worker";
import type { SelectionGrant } from "./acquisition-types";
import type { RegisterGroup } from "./download-plan";
import type { Family } from "./member-import";
import type { orderedTransfer, Settlement } from "./ordered-transfer";
import type { orderedDestination, Publication, Staging } from "./publish-versions";
import type { Candidates } from "./ordered-selection";
import type { admission } from "./selection";

export type Acquisition = Parameters<typeof admission>[0] & SelectionGrant & {
  family:Family;
  candidates:Candidates;
  register:RegisterGroup;
  transfer(offers:Parameters<typeof orderedTransfer>[1]):ReturnType<typeof orderedTransfer>;
  inspection:Parameters<typeof orderedDestination>[0]["inspection"];
  assertDownload:Parameters<typeof orderedDestination>[0]["assertDownload"];
  staging:Staging;
  publication:Publication;
  phase?:"registration"|"transfer";
  assertOpen():void;
  validateSubscription?(members:ReleaseChoice["parts"]):void;
  exhausted():void;
  restore?:{
    pending():boolean;
    verify(version:string,ids:string[]):Promise<string[]|"pending">;
    finish(items:ItemScope["items"]):void;
  };
};

export type Command = {id:string;workId:string};
export type Operation = {retire:ItemRetirement} | {settle:Settlement} |
  {resume:Publication; items:string[]; receipt:unknown} | Acquisition;

export function orderedInventory(scope:ItemScope, restore:Acquisition["restore"]) {
  return {
    *reusableVersions() {
      if (!restore) return;
      if (restore.pending()) throw new DestinationPending();
      if (scope.items.every(item=>item.active)) yield scope.items;
    },
    async publish() {
      if (!restore) throw Error("Missing restoration");
      for (const version of new Set(scope.items.map(item=>item.active!))) {
        const ids = scope.items.filter(item => item.active === version).map(item => item.id);
        const visible = await restore.verify(version,ids);
        if (visible === "pending") throw new DestinationPending();
        if (visible.length !== ids.length || ids.some(id=>!visible.includes(id)))
          throw Error("Restored publication not visible");
      }
      restore.finish(scope.items);
      return "done" as const;
    },
  };
}
