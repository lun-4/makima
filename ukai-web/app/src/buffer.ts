// Buffers that a worker owns: a snapshot first, and line diffs after it.

import type { BufferSnapshot, BufferUpdate, Line } from "./generated/makima.ts";

/** `undefined` when the diff does not fit, and only a new snapshot helps. */
export function updated(
  before: BufferSnapshot | undefined,
  update: BufferUpdate,
): BufferSnapshot | undefined {
  if (update.type === "snapshot") return { version: update.version, lines: update.lines };
  if (!before || before.version !== update.base) return undefined;
  const lines: Line[] = [...before.lines];
  let least = 0;
  for (const { start, delete: removed } of update.splices) {
    if (start < least || start + removed > lines.length) return undefined;
    least = start + removed;
  }
  // Backwards, so that the line numbers of the splices that are left stay right.
  for (const { start, delete: removed, insert } of [...update.splices].reverse()) {
    lines.splice(start, removed, ...insert);
  }
  return { version: update.version, lines };
}

export function plain(line: Line): string {
  return line.spans.map((span) => span.text).join("");
}
