import { z } from "zod";

export const tvNumberingSchema = z.object({
  scheme: z.string().min(1),
  season: z.number().int().nonnegative().nullable(),
  episode: z.number().int().nonnegative().nullable(),
  absolute: z.number().int().positive().nullable(),
  source: z.string().min(1).optional(),
}).refine((n) => n.season !== null || n.episode !== null || n.absolute !== null, {
  message: "A numbering map needs at least one provider number",
});

export type NumberedEpisode = {
  numbering: readonly Pick<z.output<typeof tvNumberingSchema>, "scheme" | "season" | "episode">[];
};

export const maxEpisodes = 64;
export const airedNumber = (item: NumberedEpisode) => item.numbering.find(n => n.scheme === "tvdb:aired");
