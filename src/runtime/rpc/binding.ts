import type { output } from "zod";
import type { CurrentProfile, ProfileFields } from "../../application/profile";
import type { bindCatalogs } from "../family-host";
import type { TorrentClient } from "../../media/torrent-client";
import type { MovieServices } from "../../movies/operations";
import type { RpcMethodDefinition } from "../../rpc/framework";
import type { AcquisitionEvents } from "../acquisition-events";
import type { AdminTransmissionReader } from "../admin-torrents";

// Startup inputs for trusted adapters, never application arguments.
export type RpcServices = {
  startTime: number;
  itemServices?: ReturnType<typeof bindCatalogs>;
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

// Legacy parameter schemas accept extension fields. Publish only the named
// operation input, even for an empty request, without an identity presenter.
export function bindFields<M extends RpcMethodDefinition, D, K extends keyof Params<M> & string>(
  method: M,
  operation: Decision<D, Pick<Params<M>, NoInfer<K>>, Result<M>>,
  fields: readonly K[],
  select: (actor: Actor<M>, parsed: Params<M>) => NoInfer<D>,
): Binding {
  return {
    method, operation,
    select(actor: Actor<M>, parsed: Params<M>) {
      const input = Object.fromEntries(fields.map(key => [key, parsed[key]]));
      return { dependencies: select(actor, parsed), input };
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
