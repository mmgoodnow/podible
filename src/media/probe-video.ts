import { videoProbeSchema, type VideoProbe } from "@podible/video/facts";

export async function probeVideo(file: string): Promise<VideoProbe> {
  const subprocess = Bun.spawn(
    [
      "ffprobe",
      "-protocol_whitelist",
      "file,pipe",
      "-v",
      "error",
      "-print_format",
      "json",
      "-show_streams",
      "-show_format",
      file,
    ],
    { stdout: "pipe", stderr: "pipe", timeout: 120_000 },
  );
  const [stdout, stderr, status] = await Promise.all([
    new Response(subprocess.stdout).text(),
    new Response(subprocess.stderr).text(),
    subprocess.exited,
  ]);
  if (status !== 0)
    throw new Error(`Movie probe failed: ${stderr.slice(0, 300)}`);
  const result = videoProbeSchema.parse(JSON.parse(stdout));
  if (
    !result.streams.some(
      (stream) =>
        stream.codec_type === "video" && !stream.disposition?.attached_pic,
    )
  )
    throw new Error("File has no playable video stream");
  if (!result.streams.some((stream) => stream.codec_type === "audio"))
    throw new Error("File has no audio stream");
  return result;
}
