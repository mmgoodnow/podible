import type { VideoProbe } from "@podible/video/facts";
import { videoFactsSchema, type VideoQualityPolicy } from "@podible/video/quality";
import { modelEvidenceText } from "../../src/media/model-evidence";

export const importClaims = videoFactsSchema.pick({ identityVerified: true, source: true, cut: true, proper: true });
export type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };

export function videoPolicyEvidence(policy: VideoQualityPolicy) {
  const label = (value: string) => modelEvidenceText(value, 80);
  return { tiers: policy.tiers.slice(0, 40).map(({ source, resolution }) => ({ source, resolution })),
    cut: policy.cut === null ? null : label(policy.cut), audioLanguages: policy.audioLanguages.slice(0, 30).map(label),
    allowedCodecs: policy.allowedCodecs.slice(0, 30).map(label), preferredCodecs: policy.preferredCodecs.slice(0, 30).map(label),
    allowHdr: policy.allowHdr, preferProper: policy.preferProper };
}

export function videoProbeEvidence(file: Pick<Candidate, "probe">, offset = 0, limit = 12) {
  const safe = (value: string | undefined) => value && /^[a-z0-9_-]{1,32}$/i.test(value) ? value : undefined;
  const streams = file.probe.streams;
  const duration = file.probe.format?.duration;
  return { format: { duration: duration && /^\d{1,9}(?:\.\d{1,9})?$/.test(duration) ? duration : undefined },
    streamCount: streams.length, nextOffset: offset + limit < streams.length ? offset + limit : null,
    streams: streams.slice(offset, offset + limit).map(stream => ({ codec_type: safe(stream.codec_type), codec_name: safe(stream.codec_name),
      width: stream.width, height: stream.height, color_transfer: safe(stream.color_transfer),
      disposition: { attached_pic: stream.disposition?.attached_pic }, tags: { language: safe(stream.tags?.language) } })) };
}
