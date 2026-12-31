// The shell with a core that decides what the test says, so without wasm. The scenarios in
// ukai-core/scenarios say what the real one does.

import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { beforeEach, test } from "node:test";
import { type Bytes, Core, type Exports, type Told } from "../src/core.ts";
import type { Input } from "../src/generated/core.ts";
import { Shell } from "../src/shell.ts";

const LENGTH_BYTES = 4;
const RELAY = "https://relay.example/";
const KEY = Array(32).fill(1);
const NET =
  "data:text/javascript,export default async () => globalThis.loadsNet(); export const Node = { start: (...given) => globalThis.startsNode(...given) };";

registerHooks({
  resolve: (name, context, next) => (name === "./net.js" ? { url: NET, shortCircuit: true } : next(name, context)),
});

const bytes = (text: string) => new TextEncoder().encode(text) as Bytes;
const text = (given: Uint8Array) => new TextDecoder().decode(given);
const settle = () => new Promise(setImmediate);

class Socket {
  static all: Socket[] = [];
  onopen = () => {};
  onclose = () => {};
  onmessage = (_: { data: ArrayBuffer }) => {};
  sent: string[] = [];

  constructor() {
    Socket.all.push(this);
  }

  send(given: Uint8Array): void {
    this.sent.push(text(given));
  }

  close(): void {
    this.sent.push("closed");
    this.onclose();
  }
}

const slots = new Map<string, string>();
const localStorage = {
  setItem: (slot: string, text: string) => {
    if (slot === "full") throw new Error("no room");
    slots.set(slot, text);
  },
  removeItem: (slot: string) => slots.delete(slot),
};
const TYPE = "image/png";
const DATA = "aW1n";

beforeEach(() => {
  Socket.all = [];
  slots.clear();
  Object.assign(globalThis, { WebSocket: Socket, location: { host: "localhost" }, localStorage });
});

/** `decide` stands in for the core. */
function shell(decide: (input: Input | { received: string }) => Told[]) {
  const heard: unknown[] = [];
  const ended: string[] = [];
  const hear = (input: Input | { received: string }) => {
    heard.push(input);
    return decide(input);
  };
  const core = {
    now: () => 0,
    handle: (_: number, input: Input) => hear(input),
    received: (_: number, stream: number, given: Uint8Array) => hear({ received: `${stream} ${text(given)}` }),
    lastPanic: () => undefined,
  };
  const it = new Shell(core as unknown as Core, true, "", (reason) => ended.push(reason));
  return { it, heard, ended };
}

test("the bytes of writes come behind the JSON, in order", () => {
  const block = (...parts: Uint8Array[]) => {
    const length = parts.reduce((sum, part) => sum + part.length, 0);
    const out = new Uint8Array(LENGTH_BYTES + length);
    new DataView(out.buffer).setUint32(0, length, true);
    let at = LENGTH_BYTES;
    for (const part of parts) {
      out.set(part, at);
      at += part.length;
    }
    return out;
  };
  const memory = { buffer: new ArrayBuffer(1024) };
  const freed: number[] = [];
  const at = 512;
  const effects = [{ write: { stream: 1 } }, "leave", { write: { stream: 2 } }];
  const told = block(block(bytes(JSON.stringify(effects))), block(bytes("one\n")), block(bytes("é")));
  let given = "";
  const exports: Partial<Exports> = {
    memory,
    alloc: () => 8,
    free: (from, length) => freed.push(from, length),
    start: () => {},
    handle: (_, from, length) => {
      given = text(new Uint8Array(memory.buffer, from, length));
      new Uint8Array(memory.buffer).set(told, at);
      return at;
    },
  };
  const core = new Core(exports as Exports, {} as never);
  const found = core.handle(0, "tick").map((effect) => {
    if (typeof effect === "string" || !("write" in effect)) return effect;
    return [effect.write.stream, text(effect.write.bytes)];
  });
  assert.deepEqual(found, [[1, "one\n"], "leave", [2, "é"]]);
  assert.equal(given, '"tick"');
  assert.deepEqual(freed, [at, told.length]);
  core.handle(0, { notice: "half \ud83d" } as never);
  assert.equal(given, JSON.stringify({ notice: "half \ufffd" }));
});

test("what an effect brings about is handled behind the effects that are left", () => {
  const { it, heard } = shell((input) =>
    input === "awake"
      ? [
          { save: { save: 1, slot: "a", text: "x" } },
          { save: { save: 2, slot: "full", text: "x" } },
          { save: { save: 3, slot: "a", text: null } },
          { log: "" },
        ]
      : [],
  );
  it.give("awake");
  const saved = (save: number, problem: string | null = null) => ({ saved: { save, problem } });
  assert.deepEqual(heard, ["awake", saved(1), saved(2, "no room"), saved(3)]);
  assert.equal(slots.size, 0);
});

test("a stream keeps what is written until it is open, and closes behind it", async () => {
  const { it, heard } = shell((input) =>
    input === "awake"
      ? [
          { open: { stream: 7, via: "daemon" } },
          { write: { stream: 7, bytes: bytes("one") } },
          { write: { stream: 7, bytes: bytes("two") } },
        ]
      : input === "asleep"
        ? [{ close: { stream: 7 } }]
        : [],
  );
  it.give("awake");
  const [socket] = Socket.all;
  await settle();
  assert.deepEqual(socket?.sent, []);
  socket?.onopen();
  await settle();
  assert.deepEqual(socket?.sent, ["one", "two"]);
  socket?.onmessage({ data: bytes("hi").buffer });
  it.give("asleep");
  await settle();
  assert.deepEqual(socket?.sent, ["one", "two", "closed"]);
  assert.deepEqual(heard, ["awake", { received: "7 hi" }, "asleep"], "nobody hears of an end that was wanted");
});

test("a daemon that is not there closes the stream once", async () => {
  const { it, heard } = shell((input) => (input === "awake" ? [{ open: { stream: 1, via: "daemon" } }] : []));
  it.give("awake");
  Socket.all[0]?.onclose();
  await settle();
  assert.equal(heard.length, 2);
  assert.ok(typeof heard[1] === "object" && "closed" in (heard[1] as object));
});

test("the network part is loaded again after it failed to, and links carry streams", async () => {
  let loads = 0;
  const dialed: unknown[] = [];
  const sent: string[] = [];
  let hangsUp = (_: string) => {};
  const stream = {
    send: async (given: Uint8Array) => sent.push(text(given)),
    finish: async () => sent.push("finished"),
    receive: () => new Promise(() => {}),
  };
  const link = {
    open: async () => stream,
    closed: () => new Promise<string>((done) => (hangsUp = done)),
    close: () => {},
  };
  const connect = async (...given: unknown[]) => {
    dialed.push(given);
    return link;
  };
  Object.assign(globalThis, {
    loadsNet: () => {
      if (!loads++) throw new Error("it did not load");
    },
    startsNode: async () => ({ id: () => "me", connect, close: async () => {} }),
  });
  const dial = (link: number): Told => ({ dial: { link, node: "desk", places: ["10.0.0.1:1", RELAY] } });
  const { it, heard } = shell((input) => {
    if (input === "awake") return [{ join: { key: KEY, relay: RELAY, looks_up: false } }, dial(1)];
    if (typeof input !== "object") return [];
    if ("link_lost" in input && input.link_lost.link === 1) return [dial(2)];
    if (!("link_up" in input)) return [];
    return [{ open: { stream: 3, via: { link: 2 } } }, { write: { stream: 3, bytes: bytes("hello") } }];
  });
  it.give("awake");
  await settle();
  await settle();
  hangsUp("gone");
  await settle();
  assert.deepEqual(heard, [
    "awake",
    { link_lost: { link: 1, reason: "it did not load" } },
    { joined: { node: "me" } },
    { link_up: { link: 2 } },
    { link_lost: { link: 2, reason: "gone" } },
  ]);
  assert.deepEqual([dialed, sent], [[["desk", RELAY]], ["hello"]]);
});

test("a question is answered once, or when the core ends", async () => {
  const { it, ended, heard } = shell((input) => {
    if (input === "tick") throw new Error("a mistake");
    if (typeof input !== "object" || !("act" in input)) return [];
    const { act } = input;
    if (typeof act === "string" || !("ask" in act) || act.ask.method === "_ukai/web/login") return [];
    const question = act.ask.question ?? 0;
    const isKnown = act.ask.method === "_ukai/nodes/list";
    const answer = isKnown ? { Ok: [] } : { Err: { text: "not now", may_be_done: false } };
    return [{ answer: { question, answer } }];
  });
  assert.deepEqual(await it.ask("_ukai/nodes/list", {}), []);
  await assert.rejects(it.ask("_ukai/projects/list", {}), /not now/);
  const open = it.ask("_ukai/web/login", {});
  it.give("tick");
  await assert.rejects(open, /a mistake/);
  assert.deepEqual(ended, ["a mistake"]);
  const { length } = heard;
  it.give("awake");
  assert.equal(heard.length, length, "a core that ended is not called again");
  await assert.rejects(it.ask("_ukai/nodes/list", {}));
});

test("the core hears of what other tabs wrote, at once or when the page is back", () => {
  const { it, heard } = shell(() => []);
  it.hear({ key: "ukai.drafts", newValue: "a" });
  it.hear({ key: "ukai.drafts", newValue: null });
  it.hear({ key: "of another page", newValue: "b" });
  it.hear({ key: null, newValue: null });
  Object.assign(globalThis, { localStorage: { "ukai.drafts": "c", "of another page": "d" } });
  it.wake();
  const stored = (text: string | null) => ({ stored: { slot: "ukai.drafts", text } });
  assert.deepEqual(heard.splice(0), [stored("a"), stored(null), stored("c"), "awake"]);
  // Another tab deleted it while this page was put away.
  Object.assign(globalThis, { localStorage: {} });
  it.wake();
  it.wake();
  assert.deepEqual(heard, [stored(null), "awake", "awake"]);
});

test("a picture that came back with its message is asked for", async () => {
  const { it } = shell((input) => {
    if (typeof input !== "object" || !("act" in input)) return [];
    const { act } = input;
    if (typeof act === "string" || !("thread" in act)) return [];
    const inThread = act.thread.act;
    if (typeof inThread === "string" || !("attachment" in inThread)) return [];
    const { question, id } = inThread.attachment;
    const answer = id === 7 ? { Ok: { type: TYPE, data: DATA } } : { Err: { text: "it is not there", may_be_done: false } };
    return [{ answer: { question, answer } }];
  });
  const blob = await it.pictures.blob("t", 7);
  assert.deepEqual([blob?.type, await blob?.text()], [TYPE, "img"]);
  await assert.rejects(it.pictures.blob("t", 8), /not there/);
});

test("only a picture that the core took is read", async () => {
  const { it, heard } = shell(() => []);
  const [taken, refused] = [new File(["img"], "a.png", { type: TYPE }), new File(["x"], "b.txt")];
  it.pictures.attach("t", [taken, refused]);
  const shown = { id: 1, name: "a.png", is_read: false };
  it.pictures.follow("t", []);
  it.pictures.follow("t", [shown]);
  it.pictures.follow("t", [shown]);
  await settle();
  const attached = { compose: { attached: { id: 1, data: DATA } } };
  assert.deepEqual(heard.slice(2), [{ act: { thread: { thread: "t", act: attached } } }]);
  assert.equal(await it.pictures.blob("t", 1), taken);
});

test("a file that cannot be read says why", async () => {
  const { it, heard } = shell(() => []);
  const file = new File([], "a.png", { type: TYPE });
  file.arrayBuffer = async () => {
    throw new Error("it was moved");
  };
  it.pictures.attach("t", [file]);
  it.pictures.follow("t", [{ id: 1, name: "a.png", is_read: false }]);
  await settle();
  const unreadable = { compose: { unreadable: { id: 1, reason: "it was moved" } } };
  assert.deepEqual(heard.slice(1), [{ act: { thread: { thread: "t", act: unreadable } } }]);
});
