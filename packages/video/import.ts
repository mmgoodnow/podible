import type { VideoProbe } from "./facts";
import { videoFactsSchema } from "./quality";

export const importClaims = videoFactsSchema.pick({ identityVerified: true, source: true, cut: true, proper: true });
export type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };
