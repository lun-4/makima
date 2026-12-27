// Runs `ukai-core.wasm`. `ukai-core-wasm/src/lib.rs` says how memory is shared, and that nothing but
// `last_panic` may be called after a trap.

import type { Effect, Input, Start, StreamId, Time } from "./generated/core.ts";

export type Bytes = Uint8Array<ArrayBuffer>;
/** An effect with the bytes of a write, which are beside the JSON. */
export type Told = Exclude<Effect, { write: unknown }> | { write: { stream: StreamId; bytes: Bytes } };

export type Exports = {
  memory: { buffer: ArrayBuffer };
  alloc(length: number): number;
  free(at: number, length: number): void;
  start(at: number, length: number): void;
  now(wall: number, steady: number): number;
  handle(now: number, at: number, length: number): number;
  received(now: number, stream: StreamId, at: number, length: number): number;
  ticket_problem(at: number, length: number, needsRelay: number): number;
  last_panic(): number;
};

const LENGTH_BYTES = 4;
const text = new TextDecoder();

export class Core {
  readonly #exports: Exports;

  constructor(exports: Exports, start: Start) {
    this.#exports = exports;
    exports.start(...this.#put(json(start)));
  }

  static async load(module: WebAssembly.Module, start: Start): Promise<Core> {
    const { exports } = await WebAssembly.instantiate(module);
    return new Core(exports as unknown as Exports, start);
  }

  now(): Time {
    return this.#exports.now(Date.now(), performance.now());
  }

  handle(now: Time, input: Input): Told[] {
    return this.#told(this.#exports.handle(now, ...this.#put(json(input))));
  }

  received(now: Time, stream: StreamId, bytes: Uint8Array): Told[] {
    return this.#told(this.#exports.received(now, stream, ...this.#put(bytes)));
  }

  /** Why a text lets this device in nowhere, if so. A browser needs a relay. */
  ticketProblem(ticket: string, needsRelay = true): string | undefined {
    const at = this.#exports.ticket_problem(...this.#put(new TextEncoder().encode(ticket)), Number(needsRelay));
    return at ? text.decode(this.#take(at)) : undefined;
  }

  /** What ended it. */
  lastPanic(): string | undefined {
    const at = this.#exports.last_panic();
    return at ? text.decode(this.#block(at)) : undefined;
  }

  #put(bytes: Uint8Array): [at: number, length: number] {
    const at = this.#exports.alloc(bytes.length) >>> 0;
    new Uint8Array(this.#exports.memory.buffer).set(bytes, at);
    return [at, bytes.length];
  }

  #block(at: number): Bytes {
    const { buffer } = this.#exports.memory;
    const from = (at >>> 0) + LENGTH_BYTES;
    const length = new DataView(buffer).getUint32(from - LENGTH_BYTES, true);
    return new Uint8Array(buffer.slice(from, from + length));
  }

  #take(at: number): Bytes {
    const block = this.#block(at);
    this.#exports.free(at, block.length + LENGTH_BYTES);
    return block;
  }

  #told(at: number): Told[] {
    const blocks = split(this.#take(at));
    const effects: Effect[] = JSON.parse(text.decode(blocks.shift()));
    return effects.map((effect) => {
      if (typeof effect === "string" || !("write" in effect)) return effect;
      return { write: { ...effect.write, bytes: blocks.shift() ?? new Uint8Array() } };
    });
  }
}

/** Half of an emoji, as some keyboards send it, is no text to the core. The length stays, and so the caret. */
function whole(_: string, value: unknown): unknown {
  return typeof value === "string" ? value.toWellFormed() : value;
}

function json(value: Start | Input): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value, whole));
}

function split(bytes: Bytes): Bytes[] {
  const lengths = new DataView(bytes.buffer);
  const blocks: Bytes[] = [];
  for (let at = 0; at < bytes.length; ) {
    const from = at + LENGTH_BYTES;
    at = from + lengths.getUint32(at, true);
    blocks.push(bytes.subarray(from, at));
  }
  return blocks;
}
