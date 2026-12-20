import { z } from "zod";
import { defaultVideoQualityPolicy, videoQualityPolicySchema } from "@podible/video/quality";

export const prowlarrSettingsSchema = z
  .object({ url: z.string().default(""), apiKey: z.string().default("") })
  .strict();

export const retentionPolicySchema = z.object({
  minimumFreeBytes: z.number().int().nonnegative().safe().default(20 * 1024 ** 3),
}).strict();
export type RetentionPolicy = z.infer<typeof retentionPolicySchema>;
export const DEFAULT_RETENTION_POLICY = retentionPolicySchema.parse({});

export function seerrBaseUrl(url: string): URL {
  try {
    const base = new URL(url.replace(/\/+$/, "") + "/");
    if (
      !["http:", "https:"].includes(base.protocol) ||
      base.username ||
      base.password ||
      base.search ||
      base.hash
    )
      throw new Error();
    return base;
  } catch {
    throw new Error(
      "Configure a valid Seerr URL without embedded credentials or query parameters",
    );
  }
}
export const seerrSettingsSchema = z
  .object({
    url: z
      .string()
      .refine((value) => {
        if (!value) return true;
        try {
          seerrBaseUrl(value);
          return true;
        } catch {
          return false;
        }
      }, "Invalid Seerr URL")
      .default(""),
    apiKey: z.string().default(""),
    pollIntervalMinutes: z.number().int().min(1).max(60).default(1),
  })
  .strict();

export const movieShadowSettingsSchema = z
  .object({
    enabled: z.boolean().default(false),
    radarrUrl: z.string().default(""),
    radarrApiKey: z.string().default(""),
    pollIntervalMinutes: z.number().int().min(1).max(1440).default(5),
    lookbackDays: z.number().int().min(1).max(90).default(7),
    maxCasesPerSync: z.number().int().min(1).max(50).default(5),
    pathMappings: z
      .array(
        z
          .object({
            remoteRoot: z.string().min(1),
            localRoot: z.string().min(1),
          })
          .strict(),
      )
      .default([]),
  })
  .strict();

export const movieSettingsSchema = z
  .object({
    shadow: movieShadowSettingsSchema.prefault({}),
    seerr: seerrSettingsSchema.prefault({}),
    tmdbAccessToken: z.string().default(""),
    managedRoot: z.string().default(""),
    plexUrl: z.string().default(""),
    plexToken: z.string().default(""),
    plexSectionId: z.string().default(""),
    plexViewPath: z.string().default(""),
    maximumReleaseBytes: z
      .number()
      .int()
      .positive()
      .safe()
      .nullable()
      .default(null),
    qualityPolicy: videoQualityPolicySchema.default(defaultVideoQualityPolicy),
  })
  .strict();
export type MovieSettings = z.infer<typeof movieSettingsSchema>;
export function defaultMovieSettings(): MovieSettings {
  return movieSettingsSchema.parse({});
}

export const tvSettingsSchema = z.object({
  sonarrUrl: z.string().default(""),
  sonarrApiKey: z.string().default(""),
  managedRoot: z.string().default(""),
  plexSectionId: z.string().default(""),
  plexViewPath: z.string().default(""),
  pollIntervalMinutes: z.number().int().min(1).max(60).default(1),
  lookbackDays: z.number().int().min(1).max(90).default(7),
  maxCasesPerSync: z.number().int().min(1).max(50).default(5),
  maximumReleaseBytes: z.number().int().positive().safe().nullable().default(null),
  pathMappings: z.array(z.object({ remoteRoot: z.string().min(1), localRoot: z.string().min(1) }).strict()).default([]),
}).strict();
export type TvSettings = z.infer<typeof tvSettingsSchema>;

const address = z.email();

export function recipientAddresses(value: string): Map<number, string> | null {
  const addresses = new Map<number, string>();
  for (const line of value.split(/\r?\n/)) {
    if (!line.trim()) continue;
    const match = /^([1-9]\d*)\s*=\s*(\S+)$/.exec(line.trim());
    const id = Number(match?.[1]), email = match?.[2];
    if (!Number.isSafeInteger(id) || !email || !address.safeParse(email).success || addresses.has(id)) return null;
    addresses.set(id, email);
  }
  return addresses;
}

export const emailSettingsSchema = z.object({
  host: z.string().trim().max(253).regex(/^[\w.:-]*$/, "Enter a hostname or IP address, not a URL.").default(""),
  port: z.number().int().min(1).max(65535).default(587),
  security: z.enum(["starttls", "tls"]).default("starttls"),
  username: z.string().default(""),
  password: z.string().default(""),
  from: z.string().refine(value => !value.trim() || address.safeParse(value.trim()).success, "Enter a sender email address.").default(""),
  recipients: z.string().refine(value => recipientAddresses(value) !== null, "Use one unique Podible user ID = email address per line.").default(""),
});

export function parseNotificationSettings(value: unknown): AppSettings["notifications"] {
  const input = (value && typeof value === "object" ? value : {}) as Partial<AppSettings["notifications"]>;
  const email = emailSettingsSchema.safeParse(input.email);
  return {
    delivery: input.delivery === "live" ? "live" : "dry-run",
    email: email.success ? email.data : emailSettingsSchema.parse({}),
    pushover: {
      enabled: input.pushover?.enabled === true,
      lifecycleEnabled: input.pushover?.lifecycleEnabled === true,
      apiToken: typeof input.pushover?.apiToken === "string" ? input.pushover.apiToken : "",
      userKey: typeof input.pushover?.userKey === "string" ? input.pushover.userKey : "",
    },
  };
}

export type AuthMode = "plex";

export type TorznabSource = {
  name: string;
  baseUrl: string;
  apiKey?: string;
  categories?: {
    audio?: string;
    ebook?: string;
  };
};

export type AppSettings = {
  prowlarr: z.infer<typeof prowlarrSettingsSchema>;
  movies: MovieSettings;
  tv: TvSettings;
  retention: RetentionPolicy;
  torznab: TorznabSource[];
  rtorrent: {
    transport: "http-xmlrpc";
    url: string;
    username?: string;
    password?: string;
    downloadPath?: string;
  };
  libraryRoot: string;
  storageRoot?: string;
  polling: {
    rtorrentMs: number;
  };
  feed: {
    title: string;
    author: string;
  };
  auth: {
    mode: AuthMode;
    appRedirectURIs: string[];
    plex: {
      productName: string;
      ownerToken: string;
      ownerClientIdentifier: string;
      machineId: string;
    };
  };
  agents: {
    apiKey: string;
    editionPreference: string;
    timeoutMs: number;
  };
  notifications: {
    delivery?: "dry-run" | "live";
    email: {
      host: string;
      port: number;
      security: "starttls" | "tls";
      username: string;
      password: string;
      from: string;
      recipients: string;
    };
    pushover: {
      enabled: boolean;
      lifecycleEnabled: boolean;
      apiToken: string;
      userKey: string;
    };
  };
};
