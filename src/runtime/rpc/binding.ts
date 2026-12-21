import type { output } from "zod";
import type { CurrentProfile, ProfileFields } from "../../application/profile";
import type { ItemServices } from "../../media/item-family";
import type { TorrentClient } from "../../media/torrent-client";
import type { MovieServices } from "../../movies/operations";
import type { RpcMethodDefinition } from "../../rpc/framework";
import type { AcquisitionEvents } from "../acquisition-events";
import type { AdminTransmissionReader } from "../admin-torrents";

// Startup inputs for trusted adapters, never application arguments.
export type RpcServices = {
  startTime: number;
  itemServices?: Pick<ItemServices, "families"> & Partial<Pick<ItemServices, "storage" | "discover">> & { client?: { id: string } };
  movieServices?: MovieServices;
  bookTorrentClient?: TorrentClient;
  acquisitionTransmission?: AdminTransmissionReader;
  acquisitionEvents?: AcquisitionEvents;
};

export type DispatchActor = {
  readonly userId: number | null;
  readonly isAdmin: boolean;
  readonly origin: string;
  readonly requestOrigin: string;
  profile(): CurrentProfile;
  profileFields(): ProfileFields;
  sessionId(): number;
};

type Actor<M extends RpcMethodDefinition> = DispatchActor &
  ("public" extends M["auth"] ? {} : { readonly userId: number });

type Params<M extends RpcMethodDefinition> = output<M["paramsSchema"]>;
type Result<M extends RpcMethodDefinition> = output<M["resultSchema"]>;
type Decision<D, I, R> = (dependencies: D, input: I) => R | Promise<R>;

// Erase only the heterogeneous pairs after checking the operation, selector
// and wire schemas together. Only dispatch holds the live server's pairs.
export type Binding = {
  method: RpcMethodDefinition;
  operation: Decision<any, any, unknown>;
  select(actor: DispatchActor, parsed: unknown): {
    dependencies: unknown;
    input: unknown;
    present?: (result: any) => unknown;
  };
};

export function bind<M extends RpcMethodDefinition, D>(
  method: M,
  operation: Decision<D, Params<M>, Result<M>>,
  select: (actor: Actor<M>, parsed: Params<M>) => NoInfer<D>,
): Binding {
  return {
    method, operation,
    select(actor: Actor<M>, input: Params<M>) {
      return { dependencies: select(actor, input), input };
    },
  };
}

// Keep credential-bearing wire fields in a per-call adapter. Neither the
// credentials nor the response formatter are handed to the operation.
export function bindPrivate<M extends RpcMethodDefinition, D, I, R>(
  method: M,
  operation: Decision<D, I, R>,
  select: (actor: Actor<M>, parsed: Params<M>) => {
    dependencies: NoInfer<D>;
    input: NoInfer<I>;
    present: (result: NoInfer<R>) => Result<M>;
  },
): Binding {
  return { method, operation, select };
}
