import { z } from "zod";
import type { VideoFacts } from "./quality";

const streamSchema = z.object({
  codec_type: z.string(),
  codec_name: z.string().optional(),
  width: z.number().optional(),
  height: z.number().optional(),
  color_transfer: z.string().optional(),
  tags: z.object({ language: z.string().optional() }).optional(),
  disposition: z.object({ attached_pic: z.number().optional() }).optional(),
});
export const videoProbeSchema = z.object({
  streams: z.array(streamSchema),
  format: z.object({ duration: z.string().optional() }).optional(),
});
export type VideoProbe = z.infer<typeof videoProbeSchema>;

/** Claims establish identity/cut/source, never override probe-derived codec, size or track facts. */
export function factsFromVideoProbe(
  probe: VideoProbe,
  claims: Pick<VideoFacts, "identityVerified" | "cut" | "source" | "proper">,
): VideoFacts {
  const video = probe.streams.find(
    (s) => s.codec_type === "video" && !s.disposition?.attached_pic,
  );
  return {
    ...claims,
    width: video?.width ?? null,
    height: video?.height ?? null,
    videoCodec: video?.codec_name ?? null,
    dynamicRange:
      !video?.color_transfer ||
      ["unknown", "unspecified"].includes(video.color_transfer)
        ? null
        : ["smpte2084", "arib-std-b67"].includes(video.color_transfer)
          ? "hdr"
          : "sdr",
    audioLanguages: probe.streams
      .filter((s) => s.codec_type === "audio")
      .map((s) => s.tags?.language ?? "und"),
  };
}
