// Keep the original request intact for catalog reconciliation and history.
// Match the exact episode IDs retired, never a mutable season number.
export const wantedTvEpisodes = `(
  SELECT m.* FROM tv_request_episodes m JOIN tv_requests owner ON owner.id=m.request_id
  WHERE NOT EXISTS (SELECT 1 FROM tv_episode_absences a
    WHERE a.target_id=owner.target_id AND a.episode_id=m.episode_id)
)`;

export const tvClaimColumns = `r.id AS requestId, r.user_id AS userId, r.created_at AS createdAt,
  CASE WHEN EXISTS (SELECT 1 FROM tv_request_origins o WHERE o.request_id=r.id)
    THEN 'seerr' ELSE 'direct' END AS source`;
