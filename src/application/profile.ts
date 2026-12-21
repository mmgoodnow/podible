import type { SessionWithUserRow } from "../app-types";

export type ProfileFields = Pick<SessionWithUserRow,
  "user_id" | "provider" | "username" | "display_name" | "thumb_url" | "is_admin" | "kind" | "expires_at">;

export function currentProfile(fields: ProfileFields) {
  return {
    user: {
      id: fields.user_id,
      provider: fields.provider,
      username: fields.username,
      displayName: fields.display_name,
      thumbUrl: fields.thumb_url,
      isAdmin: fields.is_admin === 1,
    },
    session: { kind: fields.kind, expiresAt: fields.expires_at },
  };
}

export type CurrentProfile = ReturnType<typeof currentProfile>;
