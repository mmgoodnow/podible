// The publication store only receives observations and verified outputs.
// Other changes retain their position in the decision, without their payload.
import type { Action, Change, Facts } from "./engine";

export type { Publication, SequenceExtent, Transfer, Version } from "./engine";
export type Playback = Pick<Facts,"versions"|"publications">;
export type PublishGrant = Extract<Action,{kind:"publish"|"check-publication"}>["handoff"] | null;
type Observed = Extract<Change,{kind:"activate"|"record-transfer"|"record-inspection"|"set-extent"|"set-acquisition"}>;
export type PublicationChange = Observed | Pick<Exclude<Change,Observed>,"kind">;
