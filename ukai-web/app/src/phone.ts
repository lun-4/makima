// This page as one of the user's devices. A browser reaches a machine through iroh's relay only. The
// first machine is the one whose ticket let this device in, and any other of the user's machines
// stands in for it while it is away.

import {
  type Entry,
  PEER_PROTOCOL_VERSION,
  type Peer,
  REVOKED,
  type SignedEntry,
  TICKET_PREFIX,
  TICKET_SECRET_CHARS,
} from "./generated/peer.ts";
import type { NodeInfo } from "./generated/ukai.ts";
import type { Link, Node, Stream } from "./net.d.ts";
import { type Open, Lines, chunks } from "./wire.ts";

const TICKET = new RegExp(`${TICKET_PREFIX}([0-9a-f]{64})([0-9a-f]{${TICKET_SECRET_CHARS}})(\\S*)`);
const STORED = "ukai.phone";
/** The key that a ticket is being used with, until that is done. */
const ENROLLING = "ukai.phone.enrolling";
const DIAL_LIMIT_MS = 15_000;
export const NO_RELAY =
  "This code names no relay, and a browser can reach your machine through nothing else. Start `makima daemon` there without `--relay off`, check that it is online, and make a new code.";

/** Without a relay it is of no use to a browser. */
export type Ticket = { node: string; secret: string; relay: string | undefined };

/** Finds it anywhere in a text. `undefined` when there is none. */
export function readTicket(text: string): Ticket | undefined {
  const [, node, secret, places] = TICKET.exec(text) ?? [];
  if (!node || !secret) return undefined;
  const relay = places?.split(",").find((place) => /^https?:\/\/./.test(place));
  return { node, secret, relay };
}

type Kept = {
  key: string;
  relay: string;
  /** The machines to try, the one that worked last first. */
  machines: string[];
  /** The directory as the machines signed it, by what each entry is about and who wrote it. */
  directory: Record<string, SignedEntry>;
};

/** The user shut this device out, for good. */
export class Refused extends Error {}

function refusal(reason: string): Error {
  return reason === REVOKED ? new Refused(reason) : new Error(reason);
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function unhex(text: string): Uint8Array {
  return Uint8Array.from(text.match(/../g) ?? [], (pair) => Number.parseInt(pair, 16));
}

/** Whether `news` is to stand in place of `known`, as machines decide it. */
function isNewer(news: SignedEntry, known: SignedEntry): boolean {
  const [now, before] = [read(news).stamp, read(known).stamp];
  if (now.wall_ms !== before.wall_ms) return now.wall_ms > before.wall_ms;
  if (now.counter !== before.counter) return now.counter > before.counter;
  return news.payload > known.payload;
}

function read(entry: SignedEntry): Entry {
  return JSON.parse(entry.payload);
}

/** Keeps the newest entry of every author about everything. Machines check the signatures. */
export function merged(known: Record<string, SignedEntry>, news: SignedEntry[]): Record<string, SignedEntry> {
  const directory = { ...known };
  for (const entry of news) {
    const { key, author } = read(entry);
    const about = JSON.stringify([key, author]);
    const before = directory[about];
    if (!before || isNewer(entry, before)) directory[about] = entry;
  }
  return directory;
}

async function within<T>(work: Promise<T>, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, failed) => {
    timer = setTimeout(() => failed(new Error(`${what} does not answer`)), DIAL_LIMIT_MS);
  });
  try {
    return await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
}

/** The machine lets a key in with a ticket, and may do so without this page hearing of it. So the same
 * ticket goes with the same key again, also after a reload. */
export function enrollingKey(secret: string): string {
  const known: { secret?: string; key?: string } = JSON.parse(localStorage.getItem(ENROLLING) ?? "{}");
  if (known.secret === secret && known.key) return known.key;
  const key = hex(crypto.getRandomValues(new Uint8Array(32)));
  localStorage.setItem(ENROLLING, JSON.stringify({ secret, key }));
  return key;
}

type Line = { link: Link; peer: Stream; machine: string };

export class Phone {
  #kept: Kept;
  #node: Promise<Node> | undefined;
  #line: Promise<Line> | undefined;
  readonly name: string;

  private constructor(kept: Kept, name: string) {
    this.#kept = kept;
    this.name = name;
  }

  static stored(name: string): Phone | undefined {
    const text = localStorage.getItem(STORED);
    if (!text) return undefined;
    const kept: Kept = JSON.parse(text);
    return new Phone(kept, name);
  }

  static forget(): void {
    localStorage.removeItem(STORED);
    localStorage.removeItem(ENROLLING);
  }

  /** Makes this browser one of the user's devices. It gets a key of its own, which stays here. */
  static async enroll(ticket: Ticket, name: string): Promise<Phone> {
    const { node, relay, secret } = ticket;
    if (!relay) throw new Error(NO_RELAY);
    const key = enrollingKey(secret);
    const phone = new Phone({ key, relay, machines: [node], directory: {} }, name);
    await phone.#hold(phone.#dial(node, secret));
    phone.#keep();
    localStorage.removeItem(ENROLLING);
    return phone;
  }

  #keep(): void {
    localStorage.setItem(STORED, JSON.stringify(this.#kept));
  }

  /** Remembers where else to turn when the machine of this link is away. */
  learn(nodes: NodeInfo[]): void {
    const others = nodes.filter((node) => !node.client_only).map((node) => node.id);
    const [first] = this.#kept.machines;
    const known = others.filter((node) => node !== first);
    this.#kept.machines = [...(first && others.includes(first) ? [first] : []), ...known];
    this.#keep();
  }

  async #start(): Promise<Node> {
    try {
      const net = await import("./net.js" as string);
      await net.default();
      return await net.Node.start(unhex(this.#kept.key), this.#kept.relay);
    } catch (error) {
      // It may only have failed to load, so the next one who needs it starts anew.
      this.#node = undefined;
      throw error;
    }
  }

  async #dial(machine: string, secret?: string): Promise<Line> {
    this.#node ??= this.#start();
    const node = await this.#node;
    const isFirst = this.#kept.machines[0] === machine;
    const dialed = node.connect(machine, isFirst ? this.#kept.relay : undefined);
    const link = await within(dialed, "the machine");
    const peer = await link.open();
    const lines = this.#listen(peer);
    const say = (message: Peer) =>
      peer.send(new TextEncoder().encode(`${JSON.stringify(message)}\n`));
    const next = async (): Promise<Peer> => {
      const { value, done } = await within(lines.next(), "the machine");
      if (done) throw new Error("the machine hung up");
      return value;
    };
    await say({
      type: "hello",
      version: PEER_PROTOCOL_VERSION,
      name: this.name,
      secret: secret ?? null,
      contracts: {},
      client_only: true,
    });
    const hello = await next();
    if (hello.type === "refused") throw refusal(hello.reason);
    if (hello.type === "hello" && hello.version !== PEER_PROTOCOL_VERSION) {
      const isOlder = hello.version < PEER_PROTOCOL_VERSION;
      throw new Error(
        isOlder
          ? `${hello.name} has an older version of ukai: update makima there`
          : `this page is older than ukai on ${hello.name}: put the new files where you got it from`,
      );
    }
    await say({ type: "welcome" });
    const welcome = await next();
    if (welcome.type === "refused") throw refusal(welcome.reason);
    void this.#gossip(lines, say);
    return { link, peer, machine };
  }

  async *#listen(stream: Stream): AsyncGenerator<Peer> {
    const lines = new Lines();
    for (;;) {
      const chunk = await stream.receive();
      if (!chunk) return;
      for (const line of lines.push(chunk)) {
        const said: Peer = JSON.parse(line);
        yield said;
      }
    }
  }

  /** Carries the directory between machines that never met. */
  async #gossip(lines: AsyncGenerator<Peer>, say: (said: Peer) => Promise<void>): Promise<void> {
    try {
      await say({ type: "digest", digest: [] });
      for await (const said of lines) {
        if (said.type === "digest") {
          await say({ type: "entries", entries: Object.values(this.#kept.directory) });
        } else if (said.type === "entries") {
          this.#kept.directory = merged(this.#kept.directory, said.entries);
          this.#keep();
        }
      }
    } catch {
      // The link is gone, and whoever uses it hears that.
    }
  }

  async #any(): Promise<Line> {
    let last: unknown = new Error("no machine is known");
    for (const machine of this.#kept.machines) {
      try {
        const line = await this.#dial(machine);
        const others = this.#kept.machines.filter((other) => other !== machine);
        this.#kept.machines = [machine, ...others];
        this.#keep();
        return line;
      } catch (error) {
        if (error instanceof Refused) throw error;
        last = error;
      }
    }
    throw last;
  }

  async #connected(): Promise<Line> {
    return this.#line ?? this.#hold(this.#any());
  }

  /** Everything uses this line until it breaks. */
  #hold(line: Promise<Line>): Promise<Line> {
    this.#line = line;
    line.then(
      ({ link }) => link.closed().then(() => this.#drop(line)),
      () => this.#drop(line),
    );
    return line;
  }

  #drop(line: Promise<Line>): void {
    if (this.#line === line) this.#line = undefined;
  }

  /** As a local client's connection, on a stream of its own. */
  open: Open = async (heard) => {
    const line = this.#connected();
    const { link } = await line;
    const stream = await link.open();
    let sending = stream.send(new TextEncoder().encode('{"type":"client"}\n'));
    const receive = async (): Promise<string> => {
      for (;;) {
        const chunk = await stream.receive();
        if (!chunk) return "the machine hung up";
        heard.bytes(chunk);
      }
    };
    const over = (error: unknown) => String(error);
    const ended = Promise.race([receive().catch(over), link.closed()]);
    void ended.then((reason) => heard.closed(reason));
    return {
      send: (bytes) => {
        for (const chunk of chunks(bytes)) {
          sending = sending.then(() => stream.send(chunk)).catch(() => {});
        }
      },
      close: () => void sending.then(() => stream.finish()).catch(() => {}),
    };
  };

  /** Tries again from the start, as after the phone slept, when a link may look alive and is not. */
  redial(): void {
    const line = this.#line;
    this.#line = undefined;
    void line?.then(({ link }) => link.close()).catch(() => {});
  }
}
