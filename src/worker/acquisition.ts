import { acquire, type AcquisitionFacts } from "@podible/engine/acquisition";
import { providerRetryDelay } from "@podible/application/providers";
import type { WatchedMember } from "../media/download-observation";
import type { Intent } from "./acquisition-types";
import { transferSteps, type Transfer } from "./download-plan";
import { admission } from "./selection";

type Offers = Extract<Intent, {intent:"offers"}>;
type Finished = Extract<Intent, {intent:"settle"|"terminal"}> | null;
type Evidence = Pick<Offers,"demand"|"requiresCommit"> & {intent?:never};
type Inventory = Evidence & Pick<Offers, "inventory"|"terminal"> & {transfer?:never};
type Inputs<T,A,R,D,S,I,V,C,G extends object,M extends WatchedMember> = Evidence &
  Omit<AcquisitionFacts<T,A,R,D,S,I,V,C>, "admission"|"transaction"|"retryDelay"|"transfer"> & {
    store: Parameters<typeof admission>[0];
    transfer: Omit<Transfer<R,D,S,G,M>,"register">;
  };

type Reader<Task,Input,Result> = (task:Task,input:Input)=>Result | Promise<Result>;
export type Projection<Task,Input,T,A,R,D,S,I,V,C,G extends object,M extends WatchedMember> =
  Reader<Task,Input,Finished | Inventory | Inputs<T,A,R,D,S,I,V,C,G,M>>;

export async function readAcquisition<Task,Input,T,A,R,D,S,I,V,C,G extends object,M extends WatchedMember>(
  {project,task,register}: {
    project:Projection<Task,Input,T,A,R,D,S,I,V,C,G,M>;
    task:Task;
    register?:Transfer<R,D,S,G,M>["register"];
  }, input:Input,
):Promise<Intent|null> {
  const result = await project(task,input);
  if (!result || result.intent === "settle" || result.intent === "terminal") return result;
  if ("intent" in result) throw Error("Acquisition plan must come from the engine");
  const {inventory,terminal,demand,requiresCommit} = result;
  if (!result.transfer) return {intent:"offers",inventory,terminal,demand,requiresCommit};
  if (!register) throw Error("Missing acquisition writer");
  const {store,transfer,items,assertActive,review,files,checkpoints,effects,failed,fallback} = result;
  const plan = acquire({
    items,assertActive,review,inventory,terminal,files,checkpoints,effects,failed,fallback,
    transfer:transferSteps({...transfer,register}),
    admission:admission(store),transaction:write=>store.transaction(write),retryDelay:providerRetryDelay,
  });
  return {...plan,demand,requiresCommit};
}
