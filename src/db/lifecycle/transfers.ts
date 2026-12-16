export function torrentSql() {
  return {
    keys: "torrent_keys",
    records: `(SELECT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
      k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
      FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id)`,
  };
}
