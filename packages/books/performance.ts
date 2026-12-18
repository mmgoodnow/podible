import { createHash } from "node:crypto";
import { inferLanguageFromReleaseTitles } from "@podible/policy/language";
import { z } from "zod";

export const audioEditionSchema = z.enum(["dramatized", "narrated"]);
export type AudioEdition = z.infer<typeof audioEditionSchema>;
export const audioEditionLabels: Record<AudioEdition, string> = {
  dramatized: "Dramatized / GraphicAudio",
  narrated: "Narrated audiobook",
};

export const performanceFields = {
  language:z.string().trim().toLowerCase().regex(/^[a-z]{2}$/).optional(),
  narrator:z.string().trim().min(1).max(120).regex(/^[^\p{C}]+$/u).optional(),
};
export const performanceSchema = z.strictObject(performanceFields);
export type PerformanceConstraints = z.infer<typeof performanceSchema>;
export function performancePolicy(edition:AudioEdition, {language,narrator}:PerformanceConstraints) {
  if (!language && !narrator) return edition;
  const digest = createHash("sha256").update(JSON.stringify([language,narrator?.normalize().toLowerCase()])).digest("hex");
  return edition+":"+digest;
}
export function matchesPerformance(title:string, requested:PerformanceConstraints) {
  if (requested.language && inferLanguageFromReleaseTitles([title]) !== requested.language) return false;
  if (!requested.narrator) return true;
  const words = (text:string) => text.normalize().toLowerCase().replace(/[^\p{L}\p{N}]+/gu," ").trim();
  const name = words(requested.narrator);
  return !!name && (" "+words(title)+" ").includes(" "+name+" ");
}
