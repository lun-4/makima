// Runs `ukai-core.wasm` for `ukai-web/tests/scenarios/tested.rs`, which plays the scenarios of
// ukai-core to it. One question a line, and one answer.

import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { gunzipSync } from "node:zlib";
import { Core, type Told } from "../src/core.ts";
import type { Input, Start, StreamId, Time } from "../src/generated/core.ts";

type Question =
  | { start: Start }
  | { now: Time; input: Input }
  | { now: Time; stream: StreamId; bytes: number[] }
  | { ticket: string; needs_relay: boolean };

const dist = process.env.UKAI_WEB_DIST ?? resolve(import.meta.dirname, "../../dist");
const module = new WebAssembly.Module(gunzipSync(readFileSync(resolve(dist, "ukai-core.wasm.gz"))));
let core: Core;

function told(effects: Told[]) {
  const writes = effects.flatMap((effect) =>
    typeof effect !== "string" && "write" in effect ? [Array.from(effect.write.bytes)] : [],
  );
  const left = effects.map((effect) =>
    typeof effect !== "string" && "write" in effect ? { write: { stream: effect.write.stream } } : effect,
  );
  return { effects: left, writes };
}

async function answer(asked: Question) {
  if ("start" in asked) {
    core = await Core.load(module, asked.start);
    return null;
  }
  if ("ticket" in asked) return core.ticketProblem(asked.ticket, asked.needs_relay) ?? null;
  if ("input" in asked) return told(core.handle(asked.now, asked.input));
  return told(core.received(asked.now, asked.stream, Uint8Array.from(asked.bytes)));
}

for await (const line of createInterface({ input: process.stdin })) {
  let said: object;
  try {
    said = { is: await answer(JSON.parse(line)) };
  } catch (error) {
    if (!(error instanceof WebAssembly.RuntimeError)) throw error;
    said = { ended: core?.lastPanic() ?? String(error) };
  }
  process.stdout.write(`${JSON.stringify(said)}\n`);
}
