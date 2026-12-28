import { join } from "node:path";
import type { Offering } from "../architecture/lifecycle-client";
import type { scenario } from "../architecture/lifecycle-library";

export async function albumUpgrade(root: string, app: Awaited<ReturnType<typeof scenario>>) {
  await app.tones(1);
  const mp3 = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin", "-i", join(root, "part1.m4b"), join(root, "original.mp3")]);
  if (mp3.exitCode !== 0) throw Error(mp3.stderr.toString());
  const name = "Sunburst Live Tracks 1-3 of 3";
  const original: Offering = { media: "audio", title: name + " MP3", file: "original.mp3", path: name + ".mp3" };
  const upgrade: Offering = { media: "audio", title: name + " M4B", file: "part1.m4b", path: name + ".m4b" };
  return { original, upgrade };
}
