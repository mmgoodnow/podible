import { verificationWindow } from "@podible/engine/activation";
import { z } from "zod";

const projection = z.strictObject({
  acquisitionId: z.int().positive(), versionId: z.int().positive(),
  configuration: z.string().length(64), items: z.array(z.int().positive()).min(1),
  promotion: z.string().length(64).optional(),
});

export function plexSubscription(changes:{onPlexChange?(section:string,wake:()=>void):(()=>void)|undefined},
  section:string, identity:z.infer<typeof projection>, timing?:{plexAttempts?:number;plexRetryMs?:number}) {
  return {
    source:"plex:" + section, identity:projection.parse(identity),
    window:verificationWindow(Date.now(),timing?.plexAttempts,timing?.plexRetryMs),
    listen:(wake:()=>void)=>changes.onPlexChange?.(section,wake),
  };
}
