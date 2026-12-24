// What waits for its turn, as `makima-protocol/src/queue.rs` says it for every client.

import {
  COMPACTION,
  GOES_IN_AFTER_TURN,
  GOES_IN_NEXT_STEP,
  GOES_IN_WITH_NEXT_MESSAGE,
  type InputState,
  type QueueEntry,
} from "./generated/makima.ts";

/** Whether a client lists it as waiting. The client that sent the others drew them already. */
export function isListed(entry: QueueEntry): boolean {
  return entry.type !== "message" || !entry.already_displayed;
}

export function label(entry: QueueEntry): string {
  if (entry.type === "message") return entry.text;
  return entry.instructions === undefined ? COMPACTION : `${COMPACTION} ${entry.instructions}`;
}

/** Tells the user when it goes in, as far as the worker says so. */
export function waits(entry: QueueEntry, { held }: Pick<InputState, "held">): string | undefined {
  if (entry.goes_in === "next_step") return GOES_IN_NEXT_STEP;
  if (held) return GOES_IN_WITH_NEXT_MESSAGE;
  return entry.goes_in && GOES_IN_AFTER_TURN;
}
