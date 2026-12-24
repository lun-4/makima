// Today's web client behind the small form that scenarios are written in. What only the components
// know, such as how a call is shown, is said here once more.

import { plain } from "../src/buffer.ts";
import { Daemon } from "../src/daemon.ts";
import {
  CONFIRM_CODE,
  type CopyInfo,
  type NewThread,
  PRIMARY_OFFLINE_CODE,
} from "../src/generated/ukai.ts";
import type { BufferSnapshot, PermissionAnswer, PermissionOptionKind, QueueEntryId } from "../src/generated/makima.ts";
import type { Item } from "../src/journal.ts";
import { readTicket } from "../src/phone.ts";
import { questionsOf } from "../src/question.ts";
import { isFailure, textOf } from "../src/rpc.ts";
import { Thread } from "../src/thread.ts";
import type { Fields, Json } from "./world.ts";

const STORED = "ukai.phone";
const NOT_THERE = "This thread is not there.";
const LINES = 12;
const ANSWERS: Record<string, [PermissionOptionKind, PermissionAnswer]> = {
  allow_once: ["allow_once", { type: "allow_once" }],
  allow_thread: ["allow_always", { type: "allow_session" }],
  allow_project: ["allow_always", { type: "allow_always_project" }],
  allow_always: ["allow_always", { type: "allow_always_global" }],
  deny: ["reject_once", { type: "deny" }],
};

export type Stored = {
  key: string;
  /** The machine that let this device in, where that is, and the machines to try. */
  first: string;
  relay: string | null;
  machines: string[];
};
/** An image that the user adds. It is read at once unless it `waits`. */
type Image = { name: string; type: string; data: string; waits?: boolean };

export type Action =
  | { user: "open"; thread: string }
  | { user: "leave" | "stop" | "awake" | "restart" | "forget" | "agree" | "start" }
  | { user: "type" | "read_code"; text: string }
  | { user: "send"; text?: string }
  | { user: "attach"; image: Image }
  | { user: "edit_queued" | "delete_queued"; entry: QueueEntryId }
  | { user: "answer"; permission: string; guidance?: string }
  | { user: "answer"; answers: string[][] | null }
  | { user: "answer"; login: true }
  | { user: "agent"; agent: string | null }
  | { user: "look"; call: string }
  | { user: "stop_thread" | "delete_thread"; thread: string }
  | { user: "enroll"; code: string; name: string }
  | { user: "write_new"; text: string; project?: string; machine?: string }
  | { user: "copy_from"; machine: string };

type Form = { text: string; project: string | null; machine: string | null; problem?: string; thread?: NewThread; question?: Json };

function given(fields: Record<string, Json | undefined>): Fields {
  const all = Object.entries(fields).filter(([, value]) => value !== undefined && value !== "");
  return Object.fromEntries(all) as Fields;
}

function lastLine(buffer: BufferSnapshot | undefined, printed: string | undefined): string {
  const drawn = buffer?.lines.map(plain) ?? [];
  const lines = drawn.some(Boolean) ? drawn : (printed ?? "").split("\n").slice(0, LINES);
  return lines.findLast((line) => line.trim()) ?? "";
}

function summary(input: unknown): string {
  const first = Object.values(input ?? {}).find((value) => typeof value === "string");
  return first?.split("\n")[0] ?? "";
}

export class Client {
  readonly notices: Json[] = [];
  readonly #isPhone: boolean;
  #daemon: Daemon;
  #thread: Thread | undefined;
  /** The thread that the user looks at, once it is there. */
  #wanted: string | undefined;
  #problem: string | undefined;
  #form: Form | undefined;
  #images = new Map<string, { read(): void; fail(): void }>();

  constructor(isPhone: boolean, stored: Stored | undefined) {
    this.#isPhone = isPhone;
    const kept = new Map<string, string>();
    if (stored) {
      const { key, relay, machines } = stored;
      kept.set(STORED, JSON.stringify({ key, relay, machines, directory: {} }));
    }
    const localStorage = {
      getItem: (key: string) => kept.get(key) ?? null,
      setItem: (key: string, value: string) => void kept.set(key, value),
      removeItem: (key: string) => void kept.delete(key),
    };
    Object.assign(globalThis, { localStorage });
    this.#daemon = this.#begin();
  }

  #begin(): Daemon {
    const daemon = new Daemon(this.#isPhone);
    daemon.say = (text, bad = false) => void this.notices.push({ text, is_error: bad });
    daemon.logIn(undefined);
    return daemon;
  }

  /** As the page does whenever it draws. */
  draw(): void {
    const isThere = this.#wanted !== undefined && this.#daemon.thread(this.#wanted) !== undefined;
    if (this.#thread && (!isThere || this.#thread.id !== this.#wanted)) {
      this.#thread.leave();
      this.#thread = undefined;
    }
    const info = this.#wanted === undefined ? undefined : this.#daemon.thread(this.#wanted);
    if (info && !this.#thread) this.#thread = new Thread(this.#daemon, info);
  }

  image(name: string, how: "read" | "fail"): void {
    this.#images.get(name)?.[how]();
  }

  do(action: Action): void {
    const thread = this.#thread;
    switch (action.user) {
      case "open":
        this.#wanted = action.thread;
        return;
      case "leave":
        this.#wanted = undefined;
        return;
      case "awake":
        this.#daemon.nudge();
        thread?.nudge();
        return;
      case "restart":
        this.#wanted = undefined;
        this.draw();
        // The page is gone, so nothing of it goes on.
        this.#daemon.connect = () => new Promise(() => {});
        this.#daemon = this.#begin();
        return;
      case "forget":
        return this.#daemon.forget();
      case "read_code": {
        const ticket = readTicket(action.text);
        this.#problem = ticket ? "" : undefined;
        return;
      }
      case "enroll": {
        const ticket = readTicket(action.code);
        this.#problem = undefined;
        if (!ticket) return;
        this.#daemon.rename(action.name);
        this.#daemon.enroll(ticket).catch((error) => (this.#problem = textOf(error)));
        return;
      }
      case "stop_thread":
      case "delete_thread": {
        const info = this.#daemon.thread(action.thread);
        const method = action.user === "stop_thread" ? "_ukai/threads/stop" : "_ukai/threads/delete";
        if (info) void this.#daemon.tell(method, { machine: info.machine, thread: info.id });
        return;
      }
      case "write_new":
        this.#form = { text: action.text, project: action.project ?? null, machine: action.machine ?? null };
        return;
      case "start":
        return void this.#send();
      case "agree":
        if (this.#form?.thread) void this.#start({ ...this.#form.thread, confirmed: true });
        return;
      case "copy_from":
        if (this.#form?.thread) void this.#start({ ...this.#form.thread, from: action.machine });
        return;
    }
    if (!thread) throw new Error(`no thread is open to ${action.user}`);
    switch (action.user) {
      case "type":
        thread.draft.text = action.text;
        return;
      case "send":
        if (action.text !== undefined) thread.draft.text = action.text;
        if (!thread.lost && !thread.readOnly) thread.draft.send(thread.draft.text.trim());
        return;
      case "attach":
        return this.#attach(thread, action.image);
      case "stop":
        return thread.cancel();
      case "edit_queued":
        return void thread.editQueued(action.entry);
      case "delete_queued":
        return void thread.deleteQueued(action.entry);
      case "agent":
        thread.shown = action.agent ?? undefined;
        return;
      case "look":
        return thread.want(action.call);
      case "answer":
        return this.#answer(thread, action);
    }
  }

  #attach(thread: Thread, { name, type, data, waits }: Image): void {
    const bytes = Uint8Array.from(atob(data), (letter) => letter.charCodeAt(0));
    const file = new File([bytes], name, { type });
    if (waits) {
      file.arrayBuffer = () =>
        new Promise((done, failed) => {
          const read = () => done(bytes.buffer);
          this.#images.set(name, { read, fail: () => failed(new Error("gone")) });
        });
    }
    const config = thread.agent && thread.configs.get(thread.agent);
    if (config && !config.model.vision) thread.daemon.say("This model takes no images.", true);
    else void thread.draft.add([file]);
  }

  #answer(thread: Thread, action: Extract<Action, { user: "answer" }>): void {
    const [ask] = thread.asks;
    if (!ask) throw new Error("nothing is asked");
    if (ask.kind === "permission" && "permission" in action) {
      const { guidance = "" } = action;
      const [optionId, answer] = guidance
        ? (["reject_once", { type: "deny_with_guidance", guidance }] as const)
        : (ANSWERS[action.permission] ?? []);
      if (!optionId || !answer) throw new Error(`${action.permission} is no answer`);
      thread.answer(ask, { outcome: { outcome: "selected", optionId }, _meta: { answer } });
    } else if (ask.kind === "question" && "answers" in action) {
      thread.answer(ask, { answer: action.answers ? { answers: action.answers } : { dismissed: true } });
    } else if (ask.kind === "login" && "login" in action) {
      thread.answer(ask, null);
    } else {
      throw new Error(`a ${ask.kind} is not answered like this`);
    }
  }

  /** The form for a new thread is a component, so this stands in for it and proves nothing about it. */
  async #send(): Promise<void> {
    const form = this.#form;
    if (!form) return;
    delete form.problem;
    try {
      const { text, project, machine } = form;
      const message = { text, project, machine, machine_chosen: machine !== null };
      const route = await this.#daemon.ask("_ukai/threads/route", { message });
      const places = { machine: route.machine, project: route.project };
      await this.#start({ ...places, cwd: null, model: null, prompt: route.text, from: null, confirmed: false });
    } catch (error) {
      form.problem = textOf(error);
    }
  }

  async #start(thread: NewThread): Promise<void> {
    const form = this.#form;
    if (!form) return;
    form.thread = thread;
    delete form.question;
    try {
      const started = await this.#daemon.ask("_ukai/threads/start", { thread });
      this.#form = undefined;
      this.#wanted = started.thread;
    } catch (error) {
      if (isFailure(error, CONFIRM_CODE)) {
        const { files, bytes, from, confirm } = error.data;
        form.question = { copy: { files, bytes, from, ...(confirm && { question: confirm }) } };
      } else {
        form.problem = textOf(error);
        const sources: CopyInfo[] = (isFailure(error, PRIMARY_OFFLINE_CODE) && error.data) || [];
        if (sources.length) form.question = { choose_source: sources.map(({ place }) => place.machine) };
      }
    }
  }

  // What the user sees

  look(): Fields {
    const { contact, threads, nodes, projects, copies, warning } = this.#daemon;
    const isRefused = contact.kind === "out" && contact.reason;
    const states = { looking: "connecting", up: "connected", lost: "lost", out: isRefused ? "refused" : "out" };
    return {
      contact: given({ state: states[contact.kind], reason: "reason" in contact ? contact.reason : undefined }),
      warning,
      enrolled: localStorage.getItem(STORED) !== null,
      code: this.#problem === undefined ? { ok: false } : { ok: !this.#problem, problem: this.#problem },
      threads: threads.map(({ id, title, state, online, folder_missing }) => ({
        id,
        title,
        state: state.state,
        is_online: online,
        is_read_only: folder_missing,
      })),
      machines: nodes.map(({ id, name, online }) => ({ id, name, is_online: online })),
      projects: projects.map(({ id, name }) => ({
        id,
        name,
        copying: [...copies.values()].filter((copy) => copy.project === id).map(({ machine }) => machine),
      })),
      new_thread: this.#form
        ? given({ text: this.#form.text, problem: this.#form.problem, question: this.#form.question })
        : null,
      thread: this.#seen(),
    };
  }

  #seen(): Json {
    const thread = this.#thread;
    if (!thread) return this.#wanted === undefined ? null : { link: { state: "lost", reason: NOT_THERE } };
    const { agent, journal, lost, readOnly, ready, draft } = thread;
    const live = agent ? thread.live.get(agent) : undefined;
    const seen = given({
      text: live?.text,
      thinking: live?.thinking,
      retry: live?.retry,
      coming: live?.coming.size ? [...live.coming.values()] : undefined,
    });
    const state = lost ? "lost" : readOnly ? "read_only" : ready ? "ready" : "opening";
    return {
      link: given({ state, reason: lost?.reason }),
      title: journal.title || (thread.info?.title ?? ""),
      items: journal.items(agent).map((item) => this.#item(thread, item)),
      live: Object.keys(seen).length ? seen : null,
      is_working: thread.works,
      failure: (agent && thread.failures.get(agent)) ?? null,
      asks: thread.asks.map((ask) => {
        const from = ask.from;
        if (ask.kind === "login") return given({ kind: "other", from });
        if (ask.kind === "question") {
          const asked = questionsOf(ask.params.questions);
          const questions = asked.map(({ question, many, options }) => ({ text: question, takes_many: many, options }));
          return given({ kind: "question", from, questions });
        }
        const { tool, scopes } = ask.params._meta;
        return given({ kind: "permission", from, tool, scope: scopes.join("\n") });
      }),
      waiting: thread.queue.map(({ text, waits, entry }) =>
        given({ text, goes_in: waits, pictures: (entry.type === "message" && entry.images) || undefined }),
      ),
      draft: { text: draft.text, pictures: draft.pictures.length },
      agents: journal.agents().map((id) => journal.labels.get(id) ?? ""),
      history: thread.history,
    };
  }

  #item(thread: Thread, item: Item): Json {
    switch (item.kind) {
      case "user":
        return given({ user: item.text || null, pictures: item.pictures.length || undefined });
      case "agent":
        return { agent: item.text };
      case "thinking":
        return { thinking: item.text };
      case "note":
        // The journal does not keep whether it is an error.
        return { note: item.text, is_error: false };
      case "tool": {
        const tool = thread.tool(item.id);
        const result = thread.journal.results.get(item.id);
        return given({
          call: item.id,
          name: item.name,
          header: tool.header ?? summary(item.input),
          state: result ? (result.is_error ? "failed" : "done") : "running",
          text: result?.content,
          last_line: result ? undefined : lastLine(tool.live ?? tool.body, tool.output),
        });
      }
    }
  }
}
