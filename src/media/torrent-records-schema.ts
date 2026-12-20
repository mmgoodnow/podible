import type { TorrentOwnership } from "@podible/lifecycle/registration";
export { torrentLocation, type TorrentOwnership } from "@podible/lifecycle/registration";

export type TorrentRecord = TorrentOwnership & {
  id: number; transfer_id: string; client_id: string; native_id: string; location_json: string; offer_key: string; observation_json: string | null;
};
