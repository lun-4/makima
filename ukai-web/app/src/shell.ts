// Carries out what `ukai-core` decides, in a browser. `ukai-core/src/lib.rs` says what a shell has to
// keep to. One shell runs one core: when that ends, a new shell begins with what was saved.

import { type Bytes, Core, type Told } from "./core.ts";
import look from "./generated/look.ts";
import type { Action, Effect, Input, Key, LinkId, QuestionId, StreamId, SessionAction } from "./generated/core.ts";
import type { Answers, Requests } from "./generated/ukai.ts";
import type { Link, Node } from "./net.d.ts";
import { Pictures } from "./pictures.ts";
import { Store } from "./store.ts";

/** What `ukai-daemon/src/web.rs` calls itself. Any other server sends the page to a phone. */
const DAEMON = "ukai-daemon";
const SLOTS = "ukai.";
const KEY_BYTES = 32;
const SEED_BYTES = 10;
/** Not an animation frame: those stop while the page is in the background. */
const FRAME_MS = 16;
/** A browser fires later timers at once. */
const LONGEST_WAIT_MS = 2 ** 31 - 1;
const SILENT = "the daemon does not answer";
const HUNG_UP = "the daemon hung up";

type Asked = keyof Requests & keyof Answers;
type Effects = Extract<Effect, object>;
type Of<Name extends string> = Extract<Effects, Record<Name, unknown>>[Name];
type Received = { stream: StreamId; bytes: Uint8Array };
/** The end of a stream that is open. */
type End = { send(bytes: Bytes): unknown; finish(): unknown };
type Stream = { write(bytes: Bytes): void; close(): void };
type Joined = { key: Key; relay: string | null; node?: Promise<Node> | undefined };
type Question = { done(answer: unknown): void; failed(error: Error): void };

/** The file, and whether a daemon of this machine sent it. */
export type Program = { module: WebAssembly.Module; isServed: boolean };

export async function loadProgram(): Promise<Program> {
  const answer = await fetch("ukai-core.wasm");
  if (!answer.ok) throw new Error(`ukai-core.wasm did not load: ${answer.status} ${answer.statusText}`);
  // Not every web server knows the type that compiling from the stream needs.
  const module = await WebAssembly.compile(await answer.arrayBuffer());
  return { module, isServed: answer.headers.get("server") === DAEMON };
}

export function textOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** What the core saved, by the name of the slot. */
function saved(): [slot: string, text: string][] {
  return Object.entries(localStorage).filter(([slot]) => slot.startsWith(SLOTS));
}

export class Shell {
  readonly store = new Store();
  readonly pictures = new Pictures(this);
  readonly isServed: boolean;
  /** What the page was opened with. */
  readonly text: string;
  readonly #core: Core;
  readonly #ended: (reason: string) => void;
  readonly #inputs: (Input | Received)[] = [];
  #isBusy = false;
  #isOver = false;
  readonly #streams = new Map<StreamId, Stream>();
  readonly #links = new Map<LinkId, Promise<Link>>();
  #joined: Joined | undefined;
  readonly #questions = new Map<QuestionId, Question>();
  /** Those that had something when this page last heard of them. */
  readonly #slots = new Set(saved().map(([slot]) => slot));
  #lastQuestion = 0;
  #timer: ReturnType<typeof setTimeout> | undefined;

  constructor(core: Core, isServed: boolean, text: string, ended: (reason: string) => void) {
    this.#core = core;
    this.isServed = isServed;
    this.text = text;
    this.#ended = ended;
  }

  /** `ended` hears why the core ended by a mistake. Then nothing here does anything any more. */
  static async start({ module, isServed }: Program, text: string, ended: (reason: string) => void): Promise<Shell> {
    const core = await Core.load(module, {
      stored: Object.fromEntries(saved()),
      text,
      is_served: isServed,
      seed: [...crypto.getRandomValues(new Uint8Array(SEED_BYTES))],
      screen: {
        name: isServed ? "web" : "phone",
        needs_relay: true,
        is_rich: true,
        has_milestones: false,
        appearance: look.appearance,
        themes: [],
        own_menus: [],
      },
    });
    return new Shell(core, isServed, text, ended);
  }

  /** What an effect brings about comes behind what is there already. */
  give(input: Input | Received): void {
    if (this.#isOver) return;
    this.#inputs.push(input);
    if (this.#isBusy) return;
    this.#isBusy = true;
    try {
      for (let next = this.#inputs.shift(); next; next = this.#inputs.shift()) {
        const now = this.#core.now();
        const effects =
          typeof next === "object" && "bytes" in next
            ? this.#core.received(now, next.stream, next.bytes)
            : this.#core.handle(now, next);
        for (const effect of effects) this.#carryOut(effect, now);
      }
    } catch (error) {
      this.#end(error);
    } finally {
      this.#isBusy = false;
    }
  }

  /** The user or the network is back. A page that was put away heard nothing of other tabs. */
  wake(): void {
    const now = new Map(saved());
    for (const key of new Set([...this.#slots, ...now.keys()])) this.hear({ key, newValue: now.get(key) ?? null });
    this.give("awake");
  }

  /** Another tab wrote what they share, or deleted it. */
  hear({ key, newValue }: Pick<StorageEvent, "key" | "newValue">): void {
    if (!key?.startsWith(SLOTS)) return;
    this.#has(key, newValue);
    this.give({ stored: { slot: key, text: newValue } });
  }

  #has(slot: string, text: string | null): void {
    if (text === null) this.#slots.delete(slot);
    else this.#slots.add(slot);
  }

  act(action: Action): void {
    this.give({ act: action });
  }

  tell(thread: string, act: SessionAction): void {
    this.act({ thread: { thread, act } });
  }

  leave(thread: string): void {
    this.act({ leave: { thread } });
    this.store.leave(thread);
  }

  enroll(ticket: string, name: string): void {
    const key = [...crypto.getRandomValues(new Uint8Array(KEY_BYTES))];
    this.act({ enroll: { ticket, name, key } });
  }

  ticketProblem(ticket: string): string | undefined {
    return this.#core.ticketProblem(ticket);
  }

  ask<M extends Asked>(method: M, params: Requests[M]): Promise<Answers[M]> {
    return this.#question((question) => this.act({ ask: { question, method, params } }));
  }

  /** As {@link ask}, for something whose only answer is that it is done. */
  async do<M extends Asked>(method: M, params: Requests[M], done?: string): Promise<void> {
    try {
      await this.ask(method, params);
      if (done) this.store.say(done);
    } catch (error) {
      this.complain(error);
    }
  }

  complain = (error: unknown): void => this.store.say(textOf(error), true);

  /** One of an item of the agent on screen. */
  picture(thread: string, item: number, picture: number): Promise<{ type: string; data: string }> {
    return this.#question((question) => this.tell(thread, { picture: { question, item, picture } }));
  }

  /** One that waits in the field with its message. */
  attachment(thread: string, id: number): Promise<{ type: string; data: string }> {
    return this.#question((question) => this.tell(thread, { attachment: { question, id } }));
  }

  /** The only place that says what an answer is. */
  #question<T>(ask: (question: QuestionId) => void): Promise<T> {
    return new Promise<T>((done, failed) => {
      if (this.#isOver) return failed(new Error("the page starts anew"));
      const question = ++this.#lastQuestion;
      this.#questions.set(question, { done: done as (answer: unknown) => void, failed });
      ask(question);
    });
  }

  #end(error: unknown): void {
    const reason = this.#core.lastPanic() ?? textOf(error);
    this.#isOver = true;
    clearTimeout(this.#timer);
    for (const stream of this.#streams.values()) stream.close();
    this.#leave();
    for (const { failed } of this.#questions.values()) failed(new Error(reason));
    this.#ended(reason);
  }

  #carryOut(effect: Told, now: number): void {
    if (effect === "leave") this.#leave();
    else if ("write" in effect) this.#streams.get(effect.write.stream)?.write(effect.write.bytes);
    else if ("open" in effect) this.#open(effect.open);
    else if ("close" in effect) this.#close(effect.close.stream);
    else if ("join" in effect) {
      this.#leave();
      this.#joined = effect.join;
    } else if ("dial" in effect) void this.#dial(effect.dial);
    else if ("hang_up" in effect) this.#hangUp(effect.hang_up.link);
    else if ("save" in effect) this.#save(effect.save);
    else if ("answer" in effect) this.#answer(effect.answer);
    else if ("show" in effect) {
      this.store.draw(effect.show);
      setTimeout(() => this.give("drawn"), FRAME_MS);
    } else if ("wake_at" in effect) {
      clearTimeout(this.#timer);
      if (effect.wake_at === null) return;
      const wait = Math.min(LONGEST_WAIT_MS, Math.max(0, effect.wake_at - now));
      this.#timer = setTimeout(() => this.give("tick"), wait);
    } else console.debug(effect.log);
  }

  #answer({ question, answer }: Of<"answer">): void {
    const waiting = this.#questions.get(question);
    this.#questions.delete(question);
    if ("Ok" in answer) waiting?.done(answer.Ok);
    else waiting?.failed(new Error(answer.Err.text));
  }

  #save({ save, slot, text }: Of<"save">): void {
    let problem: string | null = null;
    try {
      if (text === null) localStorage.removeItem(slot);
      else localStorage.setItem(slot, text);
      this.#has(slot, text);
    } catch (error) {
      problem = textOf(error);
    }
    this.give({ saved: { save, problem } });
  }

  // Streams

  #open({ stream, via }: Of<"open">): void {
    const opened = via === "daemon" ? this.#socket(stream) : this.#onLink(stream, via.link);
    let last: Promise<unknown> = opened;
    const next = (act: (end: End) => unknown) => {
      // Whoever reads the stream hears that it broke.
      last = last.then(async () => act(await opened)).catch(() => {});
    };
    this.#streams.set(stream, {
      write: (bytes) => next((end) => end.send(bytes)),
      close: () => next((end) => end.finish()),
    });
    opened.catch((error) => this.#closed(stream, textOf(error)));
  }

  #close(stream: StreamId): void {
    this.#streams.get(stream)?.close();
    this.#streams.delete(stream);
  }

  #closed(stream: StreamId, reason: string | null): void {
    if (this.#streams.delete(stream)) this.give({ closed: { stream, reason } });
  }

  #socket(stream: StreamId): Promise<End> {
    return new Promise((opened, failed) => {
      const socket = new WebSocket(`ws://${location.host}/socket`);
      socket.binaryType = "arraybuffer";
      socket.onopen = () => opened({ send: (bytes) => socket.send(bytes), finish: () => socket.close() });
      socket.onmessage = ({ data }: MessageEvent<ArrayBuffer>) =>
        this.give({ stream, bytes: new Uint8Array(data) });
      socket.onclose = () => {
        failed(new Error(SILENT));
        this.#closed(stream, HUNG_UP);
      };
    });
  }

  async #onLink(stream: StreamId, link: LinkId): Promise<End> {
    const end = await (await this.#links.get(link))?.open();
    if (!end) throw new Error("the link is gone");
    const receive = async () => {
      for (let bytes = await end.receive(); bytes; bytes = await end.receive()) this.give({ stream, bytes });
      return null;
    };
    void receive()
      .catch(textOf)
      .then((reason) => this.#closed(stream, reason));
    return end;
  }

  // The network of nodes

  #leave(): void {
    this.#joined?.node?.then((node) => node.close()).catch(() => {});
    this.#joined = undefined;
    this.#links.clear();
  }

  async #start(joined: Joined): Promise<Node> {
    try {
      const net = await import("./net.js" as string);
      await net.default();
      const node: Node = await net.Node.start(Uint8Array.from(joined.key), joined.relay);
      if (this.#joined === joined) this.give({ joined: { node: node.id() } });
      return node;
    } catch (error) {
      // It may only have failed to load, so the next dial starts anew.
      joined.node = undefined;
      throw error;
    }
  }

  async #connect(node: string, places: string[]): Promise<Link> {
    const joined = this.#joined;
    if (!joined) throw new Error("not on the network");
    joined.node ??= this.#start(joined);
    // A browser reaches nobody by an ip.
    return (await joined.node).connect(node, places.find((place) => place.includes("://")));
  }

  async #dial({ link, node, places }: Of<"dial">): Promise<void> {
    const dialed = this.#connect(node, places);
    this.#links.set(link, dialed);
    const over = async () => {
      const up = await dialed;
      if (this.#links.has(link)) this.give({ link_up: { link } });
      return up.closed();
    };
    const reason = await over().catch(textOf);
    if (this.#links.delete(link)) this.give({ link_lost: { link, reason } });
  }

  #hangUp(link: LinkId): void {
    this.#links
      .get(link)
      ?.then((up) => up.close())
      .catch(() => {});
    this.#links.delete(link);
  }
}
