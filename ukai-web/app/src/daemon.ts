// What the daemon tells: machines, projects and threads, for as long as this page is open.

import {
  EVENT,
  type Event as News,
  HELLO,
  type NodeInfo,
  PROTOCOL_VERSION,
  type ProjectInfo,
  REFUSED_CODE,
  type ThreadInfo,
  type Welcome,
} from "./generated/ukai.ts";
import type * as Ukai from "./generated/ukai.ts";
import type { Draft } from "./draft.ts";
import { Pauses } from "./pauses.ts";
import { Phone, Refused, type Ticket } from "./phone.ts";
import { type Answers, type Peer, type Requests, Rpc, RpcError, textOf } from "./rpc.ts";
import { Store } from "./store.ts";
import { openSocket } from "./wire.ts";

const TOKEN = "ukai.token";
const NAME = "ukai.name";

export type Contact =
  | { kind: "looking" }
  | { kind: "up" }
  | { kind: "lost"; since: number; reason: string }
  /** Nothing but a new address or ticket helps. */
  | { kind: "out"; reason: string };

export type Said = { text: string; bad: boolean; thread?: ThreadInfo };

/** What the daemon itself answers. */
type Asked = keyof Ukai.Requests & keyof Ukai.Answers;

export class Daemon extends Store {
  contact: Contact = { kind: "looking" };
  welcome: Welcome | undefined;
  nodes: NodeInfo[] = [];
  projects: ProjectInfo[] = [];
  threads: ThreadInfo[] = [];
  /** Copies on their way, by project and machine. */
  copies = new Map<string, { project: string; machine: string; text: string }>();
  /** What was typed into threads that nobody looks at now. */
  drafts = new Map<string, Draft>();
  warning = "";
  said: Said | undefined;
  /** The page is no loopback one: it is on some web server, and this is a phone. */
  readonly isPhone: boolean;
  #phone: Phone | undefined;
  #code: string | undefined;
  #running = false;
  #pauses = new Pauses();
  #main: Rpc | undefined;

  constructor(isPhone: boolean) {
    super();
    this.isPhone = isPhone;
  }

  get name(): string {
    return localStorage.getItem(NAME) ?? (this.isPhone ? "phone" : "web");
  }

  rename(name: string): void {
    localStorage.setItem(NAME, name.trim() || this.name);
  }

  /** A code from the address lets this browser in once. What it gets for it stays. */
  logIn(code: string | undefined): void {
    this.#code = code;
    this.#start();
  }

  async enroll(ticket: Ticket): Promise<void> {
    this.#phone = await Phone.enroll(ticket, this.name);
    this.contact = { kind: "looking" };
    this.#start();
  }

  forget(): void {
    localStorage.removeItem(TOKEN);
    Phone.forget();
    this.#phone = undefined;
    this.#out("This browser forgot your machines.");
    this.#main?.close();
  }

  say(text: string, bad = false, thread?: ThreadInfo): void {
    this.said = { text, bad, ...(thread && { thread }) };
    this.changed();
  }

  hush(): void {
    this.said = undefined;
    this.changed();
  }

  complain = (error: unknown): void => this.say(textOf(error), true);

  machine(id: string): string {
    return this.nodes.find((node) => node.id === id)?.name ?? "another machine";
  }

  project(id: string | null | undefined): ProjectInfo | undefined {
    return this.projects.find((project) => project.id === id);
  }

  thread(id: string): ThreadInfo | undefined {
    return this.threads.find((thread) => thread.id === id);
  }

  /** Looks at the link again now, for example because the phone woke up. */
  nudge(): void {
    if (this.contact.kind === "up") {
      const alive = this.#main?.request("_ukai/nodes/list", {});
      const late = setTimeout(() => {
        this.#phone?.redial();
        this.#main?.close();
      }, 4000);
      void alive?.catch(() => {}).finally(() => clearTimeout(late));
      return;
    }
    this.#pauses.wake();
  }

  #start(): void {
    this.#phone ??= this.isPhone ? Phone.stored(this.name) : undefined;
    if (this.isPhone && !this.#phone) {
      this.#out("");
      return;
    }
    if (!this.#running) void this.#run();
  }

  #out(reason: string): void {
    this.contact = { kind: "out", reason };
    this.changed();
  }

  /** A connection that has said hello. */
  async connect(peer: Peer): Promise<Rpc> {
    const rpc = await Rpc.open(this.#phone?.open ?? openSocket, peer);
    const code = this.#code;
    const token = this.#phone ? "" : (code ?? localStorage.getItem(TOKEN) ?? "");
    const hello = { protocol_version: PROTOCOL_VERSION, token, client: this.name };
    try {
      this.welcome = await rpc.request(HELLO, hello);
    } catch (error) {
      rpc.close();
      // A code that somebody used already is no reason to give up a token that still works.
      if (code && localStorage.getItem(TOKEN)) {
        this.#code = undefined;
        return this.connect(peer);
      }
      throw error;
    }
    if (this.welcome.device_token) {
      this.#code = undefined;
      localStorage.setItem(TOKEN, this.welcome.device_token);
    }
    return rpc;
  }

  /** Asks on a connection of its own: a provider or a copy may take its time. */
  async ask<M extends Asked>(method: M, params: Requests[M]): Promise<Answers[M]> {
    const rpc = await this.connect({ notice() {}, request() {}, closed() {} });
    try {
      return await rpc.request(method, params);
    } finally {
      rpc.close();
    }
  }

  /** As {@link ask}, for something whose only answer is that it is done. */
  async tell<M extends Asked>(method: M, params: Requests[M], done?: string) {
    try {
      await this.ask(method, params);
      if (done) this.say(done);
      return true;
    } catch (error) {
      this.complain(error);
      return false;
    }
  }

  async #run(): Promise<void> {
    this.#running = true;
    while (this.#running) {
      let reason: string;
      try {
        const closed = await this.#follow();
        this.#pauses.worked();
        reason = await closed;
      } catch (error) {
        reason = textOf(error);
        if (error instanceof Refused || (error instanceof RpcError && error.code === REFUSED_CODE)) {
          this.#running = false;
          if (error instanceof RpcError) localStorage.removeItem(TOKEN);
          this.#out(reason);
          return;
        }
      }
      if (this.contact.kind === "out") {
        this.#running = false;
        return;
      }
      const since = this.contact.kind === "lost" ? this.contact.since : Date.now();
      this.contact = { kind: "lost", since, reason };
      this.changed();
      await this.#pauses.next();
    }
  }

  /** Resolves once everything is known, with a promise that resolves when the link is gone. */
  async #follow(): Promise<Promise<string>> {
    // The daemon tells again what still holds, and nothing of what ended meanwhile.
    this.copies.clear();
    this.warning = "";
    let over: (reason: string) => void = () => {};
    const closed = new Promise<string>((done) => {
      over = done;
    });
    const rpc = await this.connect({
      notice: (method, params) => {
        if (method === EVENT) this.#hear(rpc, params);
      },
      request: () => {},
      closed: over,
    });
    this.#main = rpc;
    await Promise.all([this.#directory(rpc), this.#listThreads(rpc)]);
    this.contact = { kind: "up" };
    this.changed();
    return closed;
  }

  async #directory(rpc: Rpc): Promise<void> {
    const [nodes, projects] = await Promise.all([
      rpc.request("_ukai/nodes/list", {}),
      rpc.request("_ukai/projects/list", {}),
    ]);
    this.nodes = nodes;
    this.projects = projects;
    this.#phone?.learn(nodes);
    this.changed();
  }

  async #listThreads(rpc: Rpc): Promise<void> {
    this.threads = await rpc.request("_ukai/threads/list", {});
    this.changed();
  }

  #hear(rpc: Rpc, news: News): void {
    const quietly = (work: Promise<void>) => void work.catch(() => {});
    switch (news.type) {
      case "directory_changed":
        quietly(this.#directory(rpc));
        // A folder may be gone, or back.
        quietly(this.#listThreads(rpc));
        return;
      case "threads_changed":
        quietly(this.#listThreads(rpc));
        return;
      case "restart_needed":
        this.warning = news.message;
        this.changed();
        return;
      case "push": {
        const thread = news.thread ? this.thread(news.thread.thread) : undefined;
        this.say([news.title, news.body].filter(Boolean).join(": "), false, thread);
        return;
      }
      case "plugins_changed":
        return;
      case "transfer": {
        const { project, machine, state } = news;
        const key = `${project} ${machine}`;
        if (state.state === "copying") {
          const percent = state.total ? Math.min(100, Math.floor((state.bytes * 100) / state.total)) : 0;
          this.copies.set(key, { project, machine, text: `copying ${percent}%` });
        } else {
          this.copies.delete(key);
          if (state.state === "failed") this.say(`The copy failed: ${state.message}`, true);
          quietly(this.#directory(rpc));
        }
        this.changed();
      }
    }
  }
}
