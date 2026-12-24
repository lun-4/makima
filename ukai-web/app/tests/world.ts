// What is around a client in a scenario: the daemon's socket, the network between nodes, and time.
// The test says what comes, and looks at what the client sent.

import { registerHooks } from "node:module";
import { type Heard, Lines } from "../src/wire.ts";

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Fields = { [key: string]: Json };

const HELLO = "_ukai/hello";
const CLIENT = "client";
/** What stands in for `net.js`, which is wasm. */
const NET =
  "data:text/javascript,export default async () => {}; export const Node = { start: (key) => globalThis.scenarioNode.start(key) };";

registerHooks({
  resolve: (name, context, next) => (name === "./net.js" ? { url: NET, shortCircuit: true } : next(name, context)),
});

/** One stream of the client. It has a name once the scenario expected something on it. */
export class Stream {
  name: string | undefined;
  /** What the client sent and the scenario did not expect yet. */
  sent: Fields[] = [];
  isOver = false;
  #lines = new Lines();
  #heard: Heard;

  constructor(heard: Heard) {
    this.#heard = heard;
  }

  take(bytes: Uint8Array, hear: (message: Fields) => void): void {
    for (const line of this.#lines.push(bytes)) hear(JSON.parse(line) as Fields);
  }

  say(...lines: string[]): void {
    this.#heard.bytes(new TextEncoder().encode(lines.map((line) => `${line}\n`).join("")));
  }

  end(reason: string): void {
    if (this.isOver) return;
    this.isOver = true;
    this.#heard.closed(reason);
  }
}

/** A try of the client to reach a machine. */
export type Dial = { node: string; relay: string | null; up(peer: string): void; fail(reason: string): void };

export class World {
  streams: Stream[] = [];
  dials: Dial[] = [];
  isGone = false;
  /** Those that the client used, to tell nodes who it is. */
  keys = new Set<string>();
  /** What is answered whenever the client asks for it. */
  always: { fits(message: Fields): boolean; answer: Fields }[] = [];
  /** The answer to every hello of a client. */
  welcome: Fields = {};
  /** Hangs up on everybody who uses a link. */
  #links: ((reason: string) => void)[] = [];

  /** Puts itself in place of what a browser gives to a page. */
  install(): void {
    const world = this;
    class Socket {
      onopen = () => {};
      onclose = () => {};
      onmessage = (_: { data: ArrayBuffer }) => {};
      #stream: Stream | undefined;

      constructor() {
        if (world.isGone) queueMicrotask(() => this.onclose());
        else {
          this.#stream = world.#open({
            bytes: (chunk) => this.onmessage({ data: chunk.buffer as ArrayBuffer }),
            closed: () => this.onclose(),
          });
          queueMicrotask(() => this.onopen());
        }
      }

      send(bytes: Uint8Array): void {
        if (this.#stream) world.#hear(this.#stream, bytes);
      }

      close(): void {
        this.#stream?.end("closed");
      }
    }
    const scenarioNode = {
      start: async (key: Uint8Array) => this.keys.add(String(key)) && { connect: (node: string, relay?: string | null) => world.#dial(node, relay ?? null) },
    };
    Object.assign(globalThis, { WebSocket: Socket, location: { host: "localhost" }, scenarioNode });
  }

  /** The stream with this name, or else the first without one that `fits`. */
  find(name: string, fits: (stream: Stream) => boolean): Stream | undefined {
    const known = this.streams.find((stream) => stream.name === name && !stream.isOver);
    if (known) return known;
    const found = this.streams.find((stream) => stream.name === undefined && !stream.isOver && fits(stream));
    if (found) found.name = name;
    return found;
  }

  cut(reason: string): void {
    for (const hangUp of this.#links.splice(0)) hangUp(reason);
    for (const stream of this.streams) stream.end(reason);
  }

  #open(heard: Heard): Stream {
    const stream = new Stream(heard);
    this.streams.push(stream);
    return stream;
  }

  #hear(stream: Stream, bytes: Uint8Array): void {
    if (stream.isOver) return;
    stream.take(bytes, (message) => {
      if (message["type"] === CLIENT) return;
      const known = this.always.find(({ fits }) => fits(message));
      if (known) return stream.say(JSON.stringify({ jsonrpc: "2.0", id: message["id"], ...known.answer }));
      stream.sent.push(message);
      if (message["method"] === HELLO) stream.say(JSON.stringify({ jsonrpc: "2.0", id: message["id"], ...this.welcome }));
    });
  }

  #dial(node: string, relay: string | null): Promise<object> {
    return new Promise((done, failed) => {
      const up = (peer: string) => {
        let over = (_: string) => {};
        const closed = new Promise<string>((end) => (over = end));
        const streams: Stream[] = [];
        const hangUp = (reason: string) => {
          over(reason);
          for (const stream of streams) stream.end(reason);
        };
        this.#links.push(hangUp);
        const open = async () => {
          const { stream, end } = this.#stream();
          // The first one is for what nodes say to each other.
          if (!streams.length) stream.name = peer;
          streams.push(stream);
          return end;
        };
        done({ open, closed: () => closed, close: () => hangUp("closed") });
      };
      this.dials.push({ node, relay, up, fail: (reason) => failed(new Error(reason)) });
    });
  }

  /** A stream of a link, with the end that the client has. */
  #stream(): { stream: Stream; end: object } {
    const chunks: (Uint8Array | undefined)[] = [];
    let ready = () => {};
    const push = (chunk: Uint8Array | undefined) => {
      chunks.push(chunk);
      ready();
    };
    const stream = this.#open({ bytes: push, closed: () => push(undefined) });
    const receive = async () => {
      while (!chunks.length) await new Promise<void>((come) => (ready = come));
      return chunks[0] === undefined ? undefined : chunks.shift();
    };
    const end = {
      receive,
      send: async (bytes: Uint8Array) => this.#hear(stream, bytes),
      finish: async () => stream.end("finished"),
    };
    return { stream, end };
  }
}
