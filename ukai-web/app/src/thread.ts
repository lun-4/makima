// A thread as this page follows it: its journal, what happens right now, and everything that its
// worker shows or asks. The link may go and come back. Until then the page keeps what it has.

import { updated } from "./buffer.ts";
import type { Daemon } from "./daemon.ts";
import { type Desk, Draft, type Picture } from "./draft.ts";
import look from "./generated/look.ts";
import {
  ANSWERED,
  APPEARANCE,
  ASK_WITHDRAWN,
  AUTH_REQUIRED,
  type AgentId,
  type AgentView,
  type AnswerKey,
  BAR,
  BAR_CLICK,
  type BarSnapshot,
  type BufferSnapshot,
  type BuiltinAction,
  COMMANDS_COMPLETE,
  COMMANDS_COMPLETE_UPDATE,
  COMMANDS_FRONTEND,
  COMMANDS_LIST,
  COMMANDS_NEWS,
  COMMANDS_RUN,
  EDITOR_SAVE,
  type CommandInfo,
  type CommandOutcome,
  type CompletionItem,
  type ConfigState,
  type ConfigureChange,
  type ContentBlock,
  FILES_CANCEL,
  FILES_COMPLETE,
  FILES_LIST,
  type FilesCompletion,
  HINTS,
  type HintSnapshot,
  type InputState,
  JOURNAL,
  JOURNAL_SAVED,
  JOURNAL_START,
  KEYMAPS,
  KEYMAP_PRESS,
  type KeymapEntry,
  type KeyEvent,
  type LabelParams,
  type ListPicker,
  MESSAGE_LABEL,
  METHOD_NOT_FOUND,
  type MessageLabel,
  MODELS_LIST,
  MODELS_REFRESH,
  MODES_LIST,
  type ModeInfo,
  type ModelEntry,
  NO_CLIENT_ATTACHED_CODE,
  type Notices,
  type EditorResult,
  FIELD_IN_USE,
  type FrontendAnswer,
  type FrontendRequest,
  type OpenEditor,
  PICKER_EVENT,
  type PermissionParams,
  type PermissionResult,
  type PickerResult,
  QUESTION,
  QUEUE_REMOVE,
  type QueueEntry,
  type QueueEntryId,
  type QuestionParams,
  type QuestionResult,
  RAN_ALREADY,
  SESSION_ADMITTED,
  SESSION_BACKGROUND,
  SESSION_CANCEL,
  SESSION_CONFIG,
  SESSION_CONFIGURE,
  SESSION_EVENT,
  SESSION_INPUT,
  SESSION_PROMPT,
  SESSION_REFUSED_CODE,
  SESSION_REQUEST_PERMISSION,
  SESSION_STATE,
  SESSION_SYNC,
  STATE_GET,
  STATE_SET,
  SUBSCRIBE,
  type SessionEventParams,
  type SessionReply,
  type SessionRequest,
  type SessionState,
  type SessionView,
  type ThinkingConfig,
  type ThinkingSetting,
  TOAST,
  TOAST_EVENT,
  type ToastEvent,
  TOOL_BODY,
  TOOL_BUF,
  TOOL_BUF_RESYNC,
  TOOL_CLICK,
  TOOL_HEADERS,
  TOOL_REDRAWN,
  type ToastSnapshot,
  type ToolClickTarget,
  UI_ACTION,
  type UiAction,
  VIEWS,
  WIN_COMMAND,
  WIN_EVENT,
  WIN_OPEN,
  WIN_RESYNC,
  WIN_UPDATE,
  type WinView,
  type WindowCommandParams,
  type WindowConfig,
  type WindowEvent,
} from "./generated/makima.ts";
import type { StoredThinking } from "./generated/records.ts";
import type { NewThread, Records, ThreadInfo } from "./generated/ukai.ts";
import { Cursor, Journal, type JournalRecord } from "./journal.ts";
import { fileMention } from "./mentions.ts";
import { Pauses } from "./pauses.ts";
import { isListed, label, waits } from "./queue.ts";
import { type Answers, LOST, type Notice, type Question, type Reply, type Requests, Rpc, RpcError, textOf } from "./rpc.ts";
import { Store } from "./store.ts";

const FILES_PER_ANSWER = 2000;
const MOST_FILES = 20_000;
const NOT_HERE = "the web client cannot do that";
const OPENING = "the thread is still being opened";
/** As many as the terminal client keeps by default. */
const MOST_RECALLED = 100;

export type Ask = { key: string; from: string | undefined } & (
  | { kind: "permission"; params: PermissionParams; reply: Reply<PermissionResult> }
  | { kind: "question"; params: QuestionParams; reply: Reply<QuestionResult> }
  | { kind: "login"; reply: Reply<null> }
);

export type Window = {
  win: number;
  config: WindowConfig;
  buffer: BufferSnapshot;
  /** What the client that sizes it told, in cells. */
  size: { width: number; height: number } | undefined;
  cursor: number | undefined;
};

export type Live = {
  text: string;
  thinking: string;
  /** Calls that the model writes and that are not in the journal yet. */
  coming: Map<string, string>;
  retry: string;
};

export type Tool = {
  header?: string;
  annotation?: string;
  body?: BufferSnapshot;
  /** Of a call that runs. */
  live?: BufferSnapshot;
  output?: string;
  asked?: boolean;
  clicks: ToolClickTarget[];
};

export type Menu =
  | { kind: "picker"; picker: ListPicker; reply: Reply<PickerResult> }
  | { kind: "models" | "modes" | "thinking" | "permissions" | "agents" | "keys" };

export type Choice = { label: string; insert: string; detail?: string; descend?: boolean };

function keyOf(ask: AnswerKey): string {
  return `${ask.agent_id} ${ask.ask_id}`;
}

/** A file of the worker that the user edits here. */
export type Edit = {
  file: OpenEditor;
  reply: Reply<EditorResult>;
  text: string;
  /** Somebody in the worker waits until the user is done. */
  isLive: boolean;
  /** The user wants it saved, and the worker has not said yet that it is. */
  isDone: boolean;
  problem: string | undefined;
  /** What the user wrote into files that changed before it was saved. */
  earlier: { name: string; text: string }[];
};

const textIn = (blocks: ContentBlock[]): string =>
  blocks.map((block) => (block.type === "text" ? block.text : "")).join("");

/** The path, where there is one: many files are called the same. */
export const fileOf = (file: OpenEditor): string => file.path ?? file.file_name;

const EDIT_WAITS = "Not connected. Your text stays here, and can be saved once the connection is back.";

export class Thread extends Store {
  readonly id: string;
  readonly daemon: Daemon;
  /** Since when there is no link, and why. */
  lost: { since: number; reason: string } | undefined;
  ready = false;
  /** Its folder is gone, so no worker runs and the daemon reads the journal out. */
  readOnly = false;
  journal = new Journal();
  /** The agent on screen, the main one unless the user chose another. */
  shown: AgentId | undefined;
  live = new Map<AgentId, Live>();
  /** Why the last turn of an agent, or its last compaction, came to nothing. */
  failures = new Map<AgentId, string>();
  tools = new Map<string, Tool>();
  inputs = new Map<AgentId, InputState>();
  configs = new Map<AgentId, ConfigState["config"]>();
  state: SessionState | undefined;
  asks: Ask[] = [];
  /** Who answered what was on screen a moment ago. */
  answered = "";
  windows: Window[] = [];
  menu: Menu | undefined;
  editor: Edit | undefined;
  /** What the worker wants to have edited next. */
  #edits: { file: OpenEditor; reply: Reply<EditorResult> }[] = [];
  toasts: ToastSnapshot["entries"] = [];
  bars: BarSnapshot["items"] = [];
  keymaps: KeymapEntry[] = [];
  hints: HintSnapshot["entries"] = [];
  /** What plugins call the writer of a message, by kind, agent and generation. */
  #names = new Map<string, string | undefined>();
  commands: CommandInfo[] = [];
  modes: ModeInfo[] = [];
  models: ModelEntry[] = [];
  context = { size: 0, window: 0 };
  cost = 0;
  /** The user asked for another thread in a command. */
  wants: "new" | { thread: string } | undefined;
  /** What a plugin calls the window. */
  windowTitle = "";
  /** What the user sent before, the oldest first. */
  history: string[] = [];
  /** The conversation on screen, which counts in lines as a terminal does. */
  view: { save(): WinView; restore(top: number): void } | undefined;
  /** What is being written here. */
  draft: Draft;
  /** Puts text where the user types the next message. */
  insert: ((text: string) => void) | undefined;
  files: string[] = [];
  completion: { question: number; items: CompletionItem[] } = { question: 0, items: [] };
  #walk: { id: number; dir: string } | undefined;
  #walks = 0;
  /** Looks again for what the user searches. */
  #search: (() => void) | undefined;
  #completions = 0;
  #cursor = new Cursor();
  #rpc: Rpc | undefined;
  /** Whether the worker takes prompts over this link: it refuses them before the subscription. */
  #isOpen = false;
  /** Prompts that the worker did not confirm yet, by request. */
  #sent = new Map<number, string>();
  #left = false;
  #pauses = new Pauses();
  #toldViews = "";

  constructor(daemon: Daemon, info: ThreadInfo) {
    super();
    this.daemon = daemon;
    this.id = info.id;
    const desk: Desk = {
      say: (text, bad) => daemon.say(text, bad),
      changed: () => {
        this.changed();
        this.#closeOnceSent();
      },
      agent: () => this.shown,
      send: (text, pictures, agent) => this.#send(text, pictures, agent),
    };
    this.draft = daemon.drafts.get(this.id) ?? new Draft(desk);
    this.draft.desk = desk;
    this.shown = this.draft.agent;
    daemon.drafts.delete(this.id);
    void this.#run();
  }

  get info(): ThreadInfo | undefined {
    return this.daemon.thread(this.id);
  }

  get agent(): AgentId | undefined {
    return this.shown ?? this.journal.root;
  }

  get works(): boolean {
    const input = this.agent ? this.inputs.get(this.agent) : undefined;
    return input !== undefined && input.status !== "idle";
  }

  /** What waits, in the order it goes in. */
  get queue(): { entry: QueueEntry; text: string; waits: string | undefined }[] {
    const input = this.agent ? this.inputs.get(this.agent) : undefined;
    const listed = input?.queue?.filter(isListed) ?? [];
    return listed.map((entry) => ({ entry, text: label(entry), waits: input && waits(entry, input) }));
  }

  /** Nobody looks at it any more. What was sent goes out first. */
  leave(): void {
    const { draft } = this;
    // What was not sent is there again when the thread is.
    if (draft.held === undefined && !draft.isEmpty) {
      draft.agent = this.shown;
      this.daemon.drafts.set(this.id, draft);
      this.draft = new Draft(draft.desk);
    }
    this.draft.left = true;
    this.#closeOnceSent();
  }

  #closeOnceSent(): void {
    const isUnsent = this.draft.held !== undefined || this.#sent.size > 0 || this.editor?.isDone;
    if (!this.draft.left || this.#left || (isUnsent && !this.lost)) return;
    this.#left = true;
    const { editor } = this;
    if (editor && editor.text !== editor.file.content) this.#sayUnsaved(fileOf(editor.file), editor.text);
    for (const { name, text } of editor?.earlier ?? []) this.#sayUnsaved(name, text);
    this.editor = undefined;
    this.#pauses.wake();
    this.#rpc?.close();
  }

  /** Why nothing can be sent right now. */
  get #closedFor(): string | undefined {
    if (this.lost || !this.#rpc) return "not connected";
    return this.#isOpen ? undefined : OPENING;
  }

  #send(text: string, pictures: Picture[], agent: AgentId | undefined): string | undefined {
    const closed = this.#closedFor;
    if (closed) return closed;
    const blocks: ContentBlock[] = [
      ...pictures.map(({ type, data }) => ({ type: "image" as const, data, mimeType: type })),
      ...(text ? [{ type: "text" as const, text }] : []),
    ];
    const name = /^\/(\S+)/.exec(text)?.[1];
    this.remember(text);
    if (this.commands.some((info) => info.name.replace(/^\//, "") === name)) this.run(blocks, agent);
    else this.prompt(blocks, agent);
    return undefined;
  }

  nudge(): void {
    this.#pauses.wake();
  }

  // The link

  async #run(): Promise<void> {
    while (!this.#left) {
      let reason: string;
      try {
        const closed = await this.#follow();
        this.#pauses.worked();
        reason = await closed;
      } catch (error) {
        reason = textOf(error);
      }
      this.#isOpen = false;
      if (this.#left) return;
      this.lost = { since: this.lost?.since ?? Date.now(), reason };
      this.#closeOnceSent();
      // Whatever was asked is void, and comes again.
      this.asks = [];
      this.menu = undefined;
      // Nobody else has what the user wrote.
      this.#edits = [];
      if (this.editor) {
        this.editor.isLive = false;
        this.editor.problem ??= EDIT_WAITS;
      }
      this.windows = [];
      this.#walk = undefined;
      this.changed();
      await this.#pauses.next();
    }
  }

  async #follow(): Promise<Promise<string>> {
    let over: (reason: string) => void = () => {};
    const closed = new Promise<string>((done) => {
      over = done;
    });
    const info = this.info;
    if (!info) throw new Error("the thread is not there any more");
    if (!info.online) throw new Error(`${this.daemon.machine(info.machine)} is offline`);
    if (info.folder_missing) {
      await this.#read(info);
      return this.#folderIsBack();
    }
    const rpc = await this.daemon.connect({
      notice: (...notice) => this.#hear(...notice),
      request: (...question) => this.#asked(...question),
      closed: over,
    });
    this.#rpc = rpc;
    try {
      // From here on the connection is one to the thread's worker.
      await rpc.request("_ukai/thread/open", { machine: info.machine, thread: this.id });
      rpc.notify(APPEARANCE, look.appearance);
      const after = this.#cursor.after();
      const subscribed = await rpc.request(SUBSCRIBE, {
        session_id: this.id,
        ...(after !== undefined && { after_ord: after, log_version: this.#cursor.logVersion }),
      });
      this.#cursor.caughtUp(subscribed.log_version, subscribed.next_ord);
    } catch (error) {
      rpc.close();
      throw error;
    }
    this.lost = undefined;
    this.#isOpen = true;
    this.ready = true;
    this.readOnly = false;
    this.#toldViews = "";
    this.#publish();
    if (this.editor?.problem === EDIT_WAITS) this.editor.problem = undefined;
    if (this.editor?.isDone) this.saveEditor();
    this.changed();
    void this.#recall();
    return closed;
  }

  async #read(info: ThreadInfo): Promise<void> {
    this.journal = await this.#journalOf(info);
    this.#cursor = new Cursor();
    this.lost = undefined;
    this.ready = true;
    this.readOnly = true;
    this.changed();
  }

  /** Reads a thread without a worker of it. */
  async #journalOf(info: ThreadInfo): Promise<Journal> {
    const journal = new Journal();
    let after: number | null = null;
    for (;;) {
      const page: Records = await this.daemon.ask("_ukai/threads/read", {
        machine: info.machine,
        thread: info.id,
        after_ord: after,
      });
      for (const [ord, record] of page.records) {
        const parsed: JournalRecord = JSON.parse(record);
        journal.apply(parsed);
        after = ord;
      }
      if (!page.more || !page.records.length) return journal;
    }
  }

  async #recall(): Promise<void> {
    try {
      const value = await this.#ask(STATE_GET, { type: "input_history", limit: MOST_RECALLED });
      if (value.type === "input_history") this.history = value.entries;
    } catch {
      // There is nothing to recall then, and everything else works.
    }
  }

  /** Keeps what the user sent, for every client of the worker's machine. */
  remember(entry: string): void {
    if (!entry || entry === this.history.at(-1)) return;
    this.history = [...this.history, entry].slice(-MOST_RECALLED);
    // Read again, as other clients add to it too.
    void this.#ask(STATE_SET, { type: "push_input_history", entry, limit: MOST_RECALLED }).then(
      () => this.#recall(),
      () => {},
    );
  }

  #folderIsBack(): Promise<string> {
    return new Promise((back) => {
      const look = () => {
        if (!this.#left && this.info?.folder_missing) return;
        stop();
        back("the folder is back");
      };
      const stop = this.daemon.subscribe(look);
      this.#rpc = undefined;
      this.#pauses.wake = look;
      look();
    });
  }

  #ask<M extends keyof Requests & keyof Answers>(method: M, params: Requests[M]): Promise<Answers[M]> {
    if (!this.#rpc || this.lost) return Promise.reject(new Error("not connected"));
    return this.#rpc.request(method, params);
  }

  #tell<M extends keyof Notices>(method: M, params: Notices[M]): void {
    if (!this.lost) this.#rpc?.notify(method, params);
  }

  // What the worker says

  #hear(...[method, params]: Notice): void {
    switch (method) {
      case JOURNAL_START: {
        const { after_ord } = params;
        this.#cursor.started(after_ord);
        if (after_ord === undefined) this.journal = new Journal();
        this.live.clear();
        return;
      }
      case JOURNAL: {
        const { ord, live, record } = params;
        this.#cursor.received(ord, live ?? false);
        // What was streamed is in the record now.
        for (const agent of this.journal.apply(record)) this.live.delete(agent);
        break;
      }
      case JOURNAL_SAVED:
        this.#cursor.saved(params.ord);
        return;
      case SESSION_EVENT:
        this.#happened(params);
        break;
      case SESSION_INPUT: {
        const { agent, status } = params;
        this.inputs.set(agent, params);
        if (status === "idle") this.live.delete(agent);
        break;
      }
      case SESSION_CONFIG: {
        const { agent, config } = params;
        this.configs.set(agent, config);
        if (config && agent === this.journal.root) {
          this.context.window = config.model.context_window;
        }
        break;
      }
      case SESSION_STATE:
        this.state = params;
        break;
      case SESSION_ADMITTED: {
        const { outcome, request } = params;
        // A refused one is answered with an error, and that gives the text back.
        if (typeof request === "number" && "admitted" in outcome) this.#confirm(request);
        break;
      }
      case ANSWERED: {
        const { ask, client } = params;
        if (this.#drop(ask)) this.answered = `answered on ${client}`;
        break;
      }
      case ASK_WITHDRAWN:
        this.#drop(params.ask);
        break;
      case WIN_OPEN: {
        const { win, config, buffer, size } = params;
        const others = this.windows.filter((window) => window.win !== win);
        this.windows = [...others, { win, config, buffer, size, cursor: undefined }];
        break;
      }
      case WIN_UPDATE: {
        const { win, update } = params;
        this.#window(win, (window) => {
          const buffer = updated(window.buffer, update);
          if (!buffer) this.#tell(WIN_RESYNC, { win });
          return buffer ? { ...window, buffer } : window;
        });
        break;
      }
      case WIN_COMMAND:
        this.#command(params);
        break;
      case UI_ACTION:
        this.#act(params);
        break;
      case BAR:
        this.bars = params.items;
        break;
      case KEYMAPS:
        this.keymaps = params.entries;
        break;
      case HINTS:
        this.hints = params.entries;
        break;
      case TOAST:
        this.toasts = params.entries;
        break;
      case COMMANDS_LIST:
        this.commands = params.commands;
        break;
      case COMMANDS_NEWS: {
        const { news } = params;
        if (news.type === "ran") this.#outcome(news.outcome);
        else if (news.type === "failed") this.daemon.say(news.message, true);
        break;
      }
      case COMMANDS_COMPLETE_UPDATE: {
        const { completion, question, items } = params;
        if (completion === this.#completions && question === this.completion.question) {
          this.completion = { question, items };
        }
        break;
      }
      case MODES_LIST:
        this.modes = params.modes;
        break;
      case MODELS_LIST:
        this.models = params.models;
        break;
      case TOOL_BUF: {
        const { id, agent, part, update } = params;
        const tool = this.tool(id);
        if (part === "header") break;
        const buffer = updated(tool.live, update);
        if (buffer) tool.live = buffer;
        else this.#tell(TOOL_BUF_RESYNC, { session_id: this.id, id, ...(agent && { agent }) });
        break;
      }
      case TOOL_REDRAWN: {
        const { id, body } = params;
        if (body) this.tool(id).body = body;
        break;
      }
      default:
        return;
    }
    this.#publish();
    this.changed();
  }

  #drop(ask: AnswerKey): boolean {
    const before = this.asks.length;
    this.asks = this.asks.filter((other) => other.key !== keyOf(ask));
    return this.asks.length < before;
  }

  tool(id: string): Tool {
    let tool = this.tools.get(id);
    if (!tool) {
      tool = { clicks: [] };
      this.tools.set(id, tool);
    }
    return tool;
  }

  #happened({ event, work, subagent }: SessionEventParams): void {
    const from = subagent && ("new" in subagent ? subagent.new.agent : subagent.known);
    const agent = from ?? work?.agent ?? this.journal.root;
    if (!agent) return;
    if (subagent && "new" in subagent) this.journal.labels.set(agent, subagent.new.name);
    const live = (): Live => {
      this.failures.delete(agent);
      let found = this.live.get(agent);
      if (!found) {
        found = { text: "", thinking: "", coming: new Map(), retry: "" };
        this.live.set(agent, found);
      }
      return found;
    };
    switch (event.type) {
      case "text_delta":
        live().text += event.text;
        return;
      case "thinking_delta":
        live().thinking += event.text;
        return;
      case "tool_pending":
        live().coming.set(event.id, event.name);
        return;
      case "tool_start":
        this.tool(event.id).header = event.summary;
        if (event.annotation) this.tool(event.id).annotation = event.annotation;
        return;
      case "tool_output":
        this.tool(event.id).output = event.content;
        return;
      case "live_tool_buf":
        this.tool(event.id).live = event.buffer;
        return;
      case "tool_snapshot":
        this.tool(event.id).body = event.snapshot;
        return;
      case "tool_done":
      case "background_done": {
        this.failures.delete(agent);
        const tool = this.tool(event.id);
        if (event.annotation) tool.annotation = event.annotation;
        return;
      }
      case "background_lost":
        this.journal.results.set(event.id, { content: `Background task lost: ${event.reason}`, is_error: true });
        return;
      case "retry":
        live().retry = `${event.message}. Trying again (${event.attempt}).`;
        return;
      case "turn_complete":
        this.live.delete(agent);
        this.cost += event.cost ?? 0;
        if (agent === this.journal.root) {
          this.context = { size: event.context_size ?? this.context.size, window: event.context_window };
        }
        return;
      case "control_error":
        this.daemon.say(event.message, true);
        return;
      case "turn_outcome":
        if (event.outcome.status === "failed") this.failures.set(agent, event.outcome.failure.user_message);
        else this.failures.delete(agent);
        return;
      case "compaction_started":
        this.failures.delete(agent);
        return;
      case "compaction_done":
        this.cost += event.cost ?? 0;
        if (agent === this.journal.root && event.context_size !== undefined) {
          this.context = { ...this.context, size: event.context_size };
        }
        if (event.status === "failed") {
          this.failures.set(agent, `The compaction failed: ${event.error ?? "nobody knows why"}`);
        }
        return;
      default:
        return;
    }
  }

  // What the worker asks

  #asked(...[method, params, reply]: Question): void {
    const refuse = reply.error;
    switch (method) {
      case SESSION_REQUEST_PERMISSION: {
        const { ask, subagent } = params._meta;
        this.#show({ kind: "permission", key: keyOf(ask), from: subagent?.name, params, reply });
        break;
      }
      case QUESTION: {
        const { ask, subagent } = params;
        this.#show({ kind: "question", key: keyOf(ask), from: subagent?.name, params, reply });
        break;
      }
      case AUTH_REQUIRED: {
        const { ask, subagent } = params;
        this.#show({ kind: "login", key: keyOf(ask), from: subagent?.name, reply });
        break;
      }
      case COMMANDS_FRONTEND:
        this.#frontend(params.request, reply);
        break;
      case UI_ACTION:
        this.#act(params, reply);
        break;
      default:
        refuse(METHOD_NOT_FOUND, NOT_HERE);
        return;
    }
    this.changed();
  }

  #show(ask: Ask): void {
    this.asks = [...this.asks.filter((other) => other.key !== ask.key), ask];
    this.answered = "";
  }

  /** `null` tells that the user logged in again. */
  answer<T>(ask: { key: string; reply: Reply<T> }, result: NoInfer<T>): void {
    ask.reply.result(result);
    this.asks = this.asks.filter((other) => other.key !== ask.key);
    this.changed();
  }

  #frontend(request: FrontendRequest, reply: Reply<FrontendAnswer>): void {
    switch (request.type) {
      case "open_model_picker":
        this.menu = { kind: "models" };
        break;
      case "open_tasks":
        this.menu = { kind: "agents" };
        break;
      case "reset_session":
        this.wants = "new";
        break;
      case "theme_names":
        reply.result({ names: [] });
        return;
      default:
        reply.error(-32000, `${NOT_HERE}: ${request.type.replaceAll("_", " ")}`);
        return;
    }
    reply.result({});
  }

  #act(action: UiAction, reply?: Reply<unknown>): void {
    switch (action.type) {
      case "notice":
        this.daemon.say(action.text, action.level === "error");
        return;
      case "builtin":
        this.builtin(action.action);
        return;
      case "open_list_picker":
        if (reply) this.menu = { kind: "picker", picker: action, reply };
        return;
      case "open_editor":
        if (reply) this.#edit(action, reply);
        return;
      case "message_label_changed":
        for (const key of this.#names.keys()) if (key.startsWith(`${action.label} `)) this.#names.delete(key);
        this.changed();
        return;
      case "set_window_title":
        this.windowTitle = action.title;
        return;
      case "win_save_view":
        if (this.view) reply?.result(this.view.save());
        else reply?.error(NO_CLIENT_ATTACHED_CODE, NOT_HERE);
        return;
      case "win_rest_view":
        this.view?.restore(action.scroll_top);
        reply?.result(null);
        return;
      case "session":
        if (reply) void this.#session(action.request, reply);
        return;
      default:
        return;
    }
  }

  /** What a plugin wants to know about other threads, or to do with them. */
  async #session(request: SessionRequest, reply: Reply<SessionReply>): Promise<void> {
    const here = this.info;
    if (!here) return reply.error(NO_CLIENT_ATTACHED_CODE, NOT_HERE);
    const { machine, project, cwd } = here;
    try {
      switch (request.type) {
        case "list":
        case "list_all":
        case "live": {
          const near = (other: ThreadInfo) =>
            request.type !== "list" || (other.machine === machine && other.project === project);
          reply.result(this.daemon.threads.filter(near).map(row));
          return;
        }
        case "new": {
          const thread: NewThread = {
            machine,
            project,
            cwd: project ? null : cwd,
            model: null,
            prompt: request.prompt ?? null,
            from: null,
            confirmed: false,
          };
          const started = await this.daemon.ask("_ukai/threads/start", { thread });
          reply.result(started.thread);
          if (request.focus) this.wants = { thread: started.thread };
          this.changed();
          return;
        }
        case "focus":
          reply.result(true);
          this.wants = { thread: request.id };
          this.changed();
          return;
        case "delete":
          await this.daemon.ask("_ukai/threads/delete", {
            machine: this.daemon.thread(request.id)?.machine ?? machine,
            thread: request.id,
          });
          reply.result(true);
          return;
        case "set_title": {
          const asked = this.daemon.thread(request.id);
          if (!asked) return reply.error(SESSION_REFUSED_CODE, "there is no such thread");
          const renamed = { machine: asked.machine, thread: asked.id, title: request.title };
          await this.daemon.ask("_ukai/threads/rename", renamed);
          reply.result(true);
          return;
        }
        case "read":
        case "messages": {
          const asked = this.daemon.thread(request.id);
          if (!asked) return reply.error(SESSION_REFUSED_CODE, "there is no such thread");
          // What is on screen here is as new as it gets.
          const isShown = asked.id === this.id && this.ready;
          const journal = isShown ? this.journal : await this.#journalOf(asked);
          if (request.type === "messages") {
            reply.result(journal.messages(journal.root, request.last));
            return;
          }
          const { id, title, status, updated_at } = row(asked);
          reply.result({ id, title: journal.title || title, status, updated_at, usage: journal.usage() });
          return;
        }
        default:
          reply.error(SESSION_REFUSED_CODE, NOT_HERE);
      }
    } catch (error) {
      reply.error(SESSION_REFUSED_CODE, textOf(error));
    }
  }

  // What the user does

  /** The worker has the prompt, or never will. */
  #confirm(id: number): void {
    if (this.#sent.delete(id)) this.#closeOnceSent();
  }

  prompt(blocks: ContentBlock[], agent: AgentId | undefined): void {
    const closed = this.#closedFor;
    if (closed || !this.#rpc) return this.daemon.say(closed ?? "not connected", true);
    if (agent ?? this.journal.root) this.failures.delete(agent ?? this.journal.root ?? "");
    const { id, answer } = this.#rpc.ask(SESSION_PROMPT, {
      sessionId: this.id,
      prompt: blocks,
      _meta: { when: "join", origin: "user", draws: false, ...(agent && { agent }) },
    });
    const text = textIn(blocks);
    this.#sent.set(id, text);
    // It is answered when the turn ends. A link that breaks before that takes nothing back, unless
    // the prompt was still on its way.
    answer.catch((error) => this.#giveBack(id, error, text)).finally(() => this.#confirm(id));
  }

  run(blocks: ContentBlock[], chosen: AgentId | undefined): void {
    const agent = chosen ?? this.journal.root;
    const closed = this.#closedFor;
    if (closed || !this.#rpc) return this.daemon.say(closed ?? "not connected", true);
    const { id, answer } = this.#rpc.ask(COMMANDS_RUN, {
      session_id: this.id,
      ...(agent && { agent }),
      input: blocks,
    });
    const text = textIn(blocks);
    this.#sent.set(id, text);
    answer
      .then((outcome) => this.#outcome(outcome))
      .catch((error) => this.#giveBack(id, error, text, `:\n${text}`))
      .finally(() => this.#confirm(id));
    // The answer comes when the command ends. The worker takes one after the other, so once it
    // answers this it has the command, and needs nobody here to go on.
    this.#ask(SESSION_SYNC, { session_id: this.id }).then(
      () => this.#confirm(id),
      () => {},
    );
  }

  /** The field is empty by now, so the text comes with the reason. `what` was asked for if the worker had it. */
  #giveBack(id: number, error: unknown, text: string, what = ""): void {
    const isLost = error instanceof RpcError && error.code === LOST;
    // A link that breaks takes nothing back that the worker has.
    if (!this.#sent.has(id)) return isLost ? undefined : this.daemon.say(textOf(error) + what, true);
    const reason = isLost
      ? "The link broke, and this may not have arrived. Look before you send it again"
      : `${textOf(error)}. This was not sent`;
    this.daemon.say(`${reason}:\n${text}`, true);
  }

  #outcome(outcome: CommandOutcome): void {
    if (outcome.type === "text") this.daemon.say(outcome.text);
    if (outcome.type === "aside") this.daemon.say(NOT_HERE, true);
  }

  cancel(): void {
    const agent = this.agent;
    const displayed = (agent && this.inputs.get(agent)?.presentation) || 0;
    this.#tell(SESSION_CANCEL, {
      sessionId: this.id,
      _meta: { displayed, ...(agent && { agent }) },
    });
  }

  background(): void {
    void this.#ask(SESSION_BACKGROUND, { session_id: this.id }).catch(this.daemon.complain);
  }

  async deleteQueued(id: QueueEntryId): Promise<void> {
    await this.#unqueue(id);
  }

  /** Takes a message that waits back into the field. */
  async editQueued(id: QueueEntryId): Promise<void> {
    const { draft } = this;
    if (!draft.isEmpty) return this.daemon.say(FIELD_IN_USE);
    const gone = await this.#unqueue(id);
    if (!gone) return;
    const text = label(gone.entry);
    if (draft.isEmpty && !draft.left) draft.takeBack(text, gone.images);
    else this.daemon.say(`You wrote something else meanwhile. This was not sent:\n${text}`, true);
  }

  async #unqueue(id: QueueEntryId): Promise<{ entry: QueueEntry; images: ContentBlock[] } | undefined> {
    const { agent } = this;
    if (!agent) return undefined;
    try {
      const { removed, images } = await this.#ask(QUEUE_REMOVE, { session_id: this.id, agent, id });
      if (removed) return { entry: removed, images: images ?? [] };
      this.daemon.say(RAN_ALREADY);
    } catch (error) {
      this.daemon.complain(error);
    }
    return undefined;
  }

  async configure(change: ConfigureChange): Promise<void> {
    const { agent } = this;
    if (!agent) return this.daemon.say(OPENING, true);
    await this.#ask(SESSION_CONFIGURE, { session_id: this.id, agent, change }).catch(this.daemon.complain);
  }

  builtin(action: BuiltinAction): void {
    const menus: Partial<Record<BuiltinAction, "models" | "modes" | "thinking" | "permissions" | "agents" | "keys">> = {
      model_picker: "models",
      mode_menu: "modes",
      thinking_menu: "thinking",
      permission_menu: "permissions",
      tasks: "agents",
      help: "keys",
    };
    const kind = menus[action];
    if (!kind) return this.#builtin(action);
    if (kind === "models") this.#tell(MODELS_REFRESH, { session_id: this.id });
    this.menu = { kind };
    this.changed();
  }

  #builtin(action: BuiltinAction): void {
    const { agent, journal } = this;
    switch (action) {
      case "file_picker":
        this.insert?.("@");
        return;
      case "resume_auto_scroll":
        this.view?.restore(Infinity);
        return;
      case "pop_queue": {
        const newest = this.queue.at(-1);
        if (newest) void this.deleteQueued(newest.entry.id);
        return;
      }
      case "prev_chat":
      case "next_chat": {
        const agents = journal.agents();
        const to = agents[agents.indexOf(agent ?? "") + (action === "next_chat" ? 1 : -1)];
        if (to) this.shown = to === journal.root ? undefined : to;
        this.changed();
        return;
      }
      default:
        this.daemon.say(`${NOT_HERE}: ${action.replaceAll("_", " ")}`, true);
    }
  }

  closeMenu(result?: PickerResult): void {
    const menu = this.menu;
    this.menu = undefined;
    if (menu?.kind === "picker") {
      menu.reply.result(result ?? { type: "close" });
      this.#tell(PICKER_EVENT, { picker: menu.picker.picker, event: { type: "done" } });
    }
    this.changed();
  }

  highlight(picker: number, index: number): void {
    this.#tell(PICKER_EVENT, { picker, event: { type: "change", index } });
  }

  /** One after the other, as in a terminal. */
  #edit(file: OpenEditor, reply: Reply<EditorResult>): void {
    if (this.editor?.isLive || this.editor?.isDone) {
      this.#edits.push({ file, reply });
      return;
    }
    const { editor: before } = this;
    // The name and the content of two files may be the same.
    const isSame =
      file.path !== undefined && before?.file.path === file.path && before.file.session_id === file.session_id;
    const isWritten = before !== undefined && before.text !== before.file.content;
    // Only in that same file its text tells that it was saved after all.
    const isUnsaved = isWritten && !(isSame && before.text === file.content);
    const goesOn = isUnsaved && isSame && before.file.content === file.content;
    this.editor = {
      file,
      reply,
      text: goesOn ? before.text : file.content,
      isLive: true,
      isDone: false,
      earlier: [
        ...(before?.earlier ?? []),
        ...(isUnsaved && !goesOn ? [{ name: fileOf(before.file), text: before.text }] : []),
      ],
      problem: goesOn ? `This is what you wrote into ${fileOf(file)} before, which was not saved yet.` : undefined,
    };
  }

  /** The editor is over, and what it had from before is nobody's any more. */
  #endEdit(): void {
    const { editor } = this;
    this.editor = undefined;
    for (const { name, text } of editor?.earlier ?? []) this.#sayUnsaved(name, text);
    if (editor?.isLive) editor.reply.result({ exit_code: 0 });
    const next = this.#edits.shift();
    if (next) this.#edit(next.file, next.reply);
    this.changed();
    this.#closeOnceSent();
  }

  #sayUnsaved(name: string, text: string): void {
    this.daemon.say(`${name} was not saved:\n${text}`, true);
  }

  /** What would be gone with this page. */
  get hasUnsaved(): boolean {
    const { editor } = this;
    return editor !== undefined && (editor.text !== editor.file.content || editor.earlier.length > 0);
  }

  write(text: string): void {
    if (!this.editor || this.editor.isDone) return;
    this.editor.text = text;
    this.changed();
  }

  /** The text stays on the page until the worker has saved it. */
  saveEditor(): void {
    const { editor } = this;
    if (!editor) return;
    if (editor.text === editor.file.content) return this.closeEditor();
    editor.isDone = true;
    editor.problem = this.#closedFor && EDIT_WAITS;
    this.changed();
    // It goes out again with the next connection.
    if (this.#closedFor) return;
    this.#ask(EDITOR_SAVE, { edit: editor.file.edit, content: editor.text }).then(
      () => {
        editor.file.content = editor.text;
        if (this.editor === editor) this.#endEdit();
      },
      (error) => {
        if (error instanceof RpcError && error.code === LOST) return;
        editor.isDone = false;
        editor.problem = `${textOf(error)}. Your text is only here now: copy it, or open the file again.`;
        this.changed();
        this.#closeOnceSent();
      },
    );
  }

  /** Without what the user wrote. */
  closeEditor(): void {
    this.#endEdit();
  }

  windowEvent(win: number, event: WindowEvent): void {
    this.#tell(WIN_EVENT, { win, event });
  }

  /** Runs what a plugin bound to a key, if one did. */
  press(key: KeyEvent): boolean {
    const wanted = sameKey(key);
    const found = this.keymaps.find((entry) => sameKey(entry.key) === wanted);
    if (found) this.runKeymap(found.id);
    return found !== undefined;
  }

  runKeymap(id: number): void {
    const { agent } = this;
    this.#tell(KEYMAP_PRESS, { id, ...(agent && { target: { session_id: this.id, agent } }) });
  }

  /** Who wrote a message, in the words of a plugin. Asked for once, and shown when it is there. */
  writer(label: MessageLabel, generation: number | undefined): string | undefined {
    const { agent, journal } = this;
    const config = agent && generation !== undefined && journal.config(agent, generation);
    if (!config || this.lost || this.readOnly) return undefined;
    const key = `${label} ${agent} ${generation}`;
    if (!this.#names.has(key)) {
      this.#names.set(key, undefined);
      const [name, parent] = [journal.labels.get(agent), journal.parents.get(agent)];
      const params: LabelParams = {
        label,
        agent: { id: agent, ...(name && { name }), ...(parent && { parent }) },
        model: { ...config.model, thinking: settingOf(config.thinking), fast: config.fast },
        mode: config.mode.id,
        generation,
      };
      void this.#ask(MESSAGE_LABEL, params).then(
        (result) => {
          this.#names.set(key, result.label);
          this.changed();
        },
        () => this.#names.delete(key),
      );
    }
    return this.#names.get(key);
  }

  clickBar(handle: number): void {
    this.#tell(BAR_CLICK, { handle });
  }

  toastEvent(id: number, epoch?: number): void {
    const event: ToastEvent = epoch === undefined ? { type: "dismissed" } : { type: "expired", epoch };
    this.#tell(TOAST_EVENT, { id, event });
    this.toasts = this.toasts.filter((toast) => toast.id !== id);
    this.changed();
  }

  // Tools

  /** Gets what a finished call shows, once. */
  want(id: string): void {
    const tool = this.tool(id);
    if (tool.asked || this.lost) return;
    tool.asked = true;
    void this.#body(id);
  }

  async #body(id: string): Promise<void> {
    const agent = this.agent;
    try {
      const [body, headers] = await Promise.all([
        this.#ask(TOOL_BODY, { id, ...(agent && { agent }) }),
        this.#ask(TOOL_HEADERS, { session_id: this.id, ids: [id] }),
      ]);
      const tool = this.tool(id);
      if (body.body) tool.body = body.body;
      const [header] = headers.headers;
      if (header) tool.header = header.text;
      if (header?.annotation) tool.annotation = header.annotation;
      this.changed();
    } catch {
      // The text of the result is shown instead, until the link is back.
      this.tool(id).asked = false;
    }
  }

  clickTool(id: string, target: ToolClickTarget): void {
    const tool = this.tool(id);
    tool.clicks = [...tool.clicks, target];
    const agent = this.agent;
    const params = { id, target, clicks: tool.clicks, detached: true, theme: 0 };
    this.#tell(TOOL_CLICK, { ...params, ...(agent && { agent }) });
  }

  // Completion

  get cwd(): string {
    const config = this.agent ? this.configs.get(this.agent) : undefined;
    return config?.cwd ?? this.info?.cwd ?? "";
  }

  /** Tells `show` what may be meant by `query` after an `@`, and again whenever more files were found. */
  complete(query: string, show: (choices: Choice[]) => void): void {
    const dir = this.cwd;
    this.#search = undefined;
    const choice = (label: string): Choice => {
      const descend = label.endsWith("/");
      return { label, insert: fileMention(label, descend), descend };
    };
    if (/^(\/|~|\.\.?\/)/.test(query)) {
      const found = ({ candidates }: FilesCompletion) =>
        show(candidates.map(({ path, directory }) => choice(directory && !path.endsWith("/") ? `${path}/` : path)));
      this.#ask(FILES_COMPLETE, { dir, query }).then(found, () => {});
      return;
    }
    this.#search = () => show(ranked(this.files, query).map(choice));
    this.#search();
    // A new `@` looks anew, since the agent makes files all the time.
    if (!query || this.#walk?.dir !== dir) void this.#walkFiles(dir);
  }

  async #walkFiles(dir: string): Promise<void> {
    const walk = { id: ++this.#walks, dir };
    this.#walk = walk;
    this.files = [];
    try {
      for (let done = false; !done; ) {
        const answer = await this.#ask(FILES_LIST, { walk: walk.id, dir, limit: FILES_PER_ANSWER });
        if (this.#walk !== walk || this.files.length >= MOST_FILES) {
          this.#tell(FILES_CANCEL, { walk: walk.id });
          return;
        }
        done = answer.done;
        this.files = [...this.files, ...answer.paths];
        this.#search?.();
      }
    } catch {
      // The next `@` tries it again.
      if (this.#walk === walk) this.#walk = undefined;
    }
  }

  /** Asks for candidates for the last argument of a command. They come into {@link completion}. */
  completeCommand(name: string, rest: string): void {
    const agent = this.agent;
    const config = agent ? this.configs.get(agent) : undefined;
    const words = rest.split(" ");
    const argument = words.at(-1) ?? "";
    const bytes = (text: string) => new TextEncoder().encode(text).length;
    const question = this.completion.question + 1;
    this.completion = { question, items: [] };
    this.#completions = 1;
    this.#tell(COMMANDS_COMPLETE, {
      session_id: this.id,
      completion: this.#completions,
      question,
      ...(agent && { agent }),
      name,
      arguments: rest,
      argument,
      index: words.length - 1,
      range: { start: bytes(rest) - bytes(argument), end: bytes(rest) },
      mode: config?.mode.id ?? "",
    });
  }

  // Windows

  #window(win: number, change: (window: Window) => Window): void {
    this.windows = this.windows.map((window) => (window.win === win ? change(window) : window));
  }

  #command({ win, command }: WindowCommandParams): void {
    switch (command.type) {
      case "close":
        this.windows = this.windows.filter((window) => window.win !== win);
        return;
      case "set_config":
        this.#window(win, (window) => {
          const { row, col, ...rest } = command.config;
          return { ...window, config: { ...window.config, ...rest } };
        });
        return;
      case "set_cursor":
        this.#window(win, (window) => ({ ...window, cursor: command.line }));
        return;
      case "set_visible":
        this.#window(win, (window) => ({
          ...window,
          config: { ...window.config, visible: command.visible },
        }));
        return;
      case "set_size":
        this.#window(win, (window) => ({ ...window, size: command.size }));
    }
  }

  /** Tells plugins what is on screen here, which among others fills the bars. */
  #publish(): void {
    const root = this.journal.root;
    const config = root ? this.configs.get(root) : undefined;
    if (!root || !config || !this.ready || this.lost) return;
    const input = this.inputs.get(root);
    const mode = this.modes.find((mode) => mode.id === config.mode.id);
    const agent: AgentView = {
      session_id: this.id,
      agent: root,
      name: "Main",
      subagent: false,
      finished: false,
      status: input && input.status !== "idle" ? "streaming" : "idle",
      model: { id: `${config.model.id.provider}/${config.model.id.id}`, switch_queued: false },
      thinking: shownThinking(config.settings.thinking),
      thinking_supported: config.model.thinking !== undefined && config.model.thinking !== "no",
      fast: config.settings.fast,
      workflow: config.workflow,
      mode: { id: config.mode.id, label: config.mode.label ?? mode?.label ?? config.mode.id },
      context: this.context,
      ...(this.cost > 0 && { cost: this.cost }),
      auto_scroll: true,
      closed: false,
    };
    const session: SessionView = {
      session_id: this.id,
      focused: true,
      title: this.journal.title,
      displayed_agent: root,
      active_agent: root,
      yolo: this.state?.yolo ?? false,
      restricted: false,
      storage: { connected: true },
      cwd: config.cwd,
      chat_count: this.journal.agents().length,
      running_tasks: 0,
      // Plugins put it into "(… to see tasks)", and the hint can be clicked.
      tasks_key: "tap",
      restoring: false,
      closed: false,
    };
    const views = { sessions: [session], agents: [agent] };
    const told = JSON.stringify(views);
    if (told === this.#toldViews) return;
    this.#toldViews = told;
    this.#tell(VIEWS, views);
  }
}

/** The same key, whichever of its two ways a capital letter is written in. */
function sameKey({ code, ctrl, alt, shift }: KeyEvent): string {
  const letter = typeof code === "object" && "char" in code ? code.char : undefined;
  const small = letter?.toLowerCase();
  const held = shift || (letter !== undefined && letter !== small);
  return JSON.stringify([small ?? code, Boolean(ctrl), Boolean(alt), held]);
}

/** A record says it in an object, and settings in a word or a number. */
function settingOf(thinking: StoredThinking | null): ThinkingSetting {
  switch (thinking?.kind) {
    case "effort":
      return thinking.level;
    case "budget":
      return thinking.tokens;
    default:
      return thinking?.kind ?? "off";
  }
}

/** Settings say it in a word or a number, views in an object. */
function shownThinking(setting: ThinkingSetting): ThinkingConfig {
  if (typeof setting === "number") return { kind: "budget", tokens: setting };
  if (setting === "off" || setting === "adaptive") return { kind: setting };
  return { kind: "effort", level: setting };
}

function row(thread: ThreadInfo) {
  const { id, title, updated_at, cwd, machine, state } = thread;
  const works = state.state === "working" || state.state === "copying";
  const status = state.state === "waiting" ? "needs_input" : works ? "working" : "idle";
  return { id, title, status, updated_at, cwd, machine };
}

/** Paths that have the letters of {query} in order, the closest first. */
export function ranked(paths: string[], query: string, most = 50): string[] {
  const wanted = query.toLowerCase();
  const found: [number, string][] = [];
  for (const path of paths) {
    const text = path.toLowerCase();
    let at = -1;
    let gaps = 0;
    for (const letter of wanted) {
      const next = text.indexOf(letter, at + 1);
      if (next < 0) {
        gaps = -1;
        break;
      }
      gaps += next - at - 1;
      at = next;
    }
    if (gaps < 0) continue;
    const name = text.slice(text.replace(/\/$/, "").lastIndexOf("/") + 1);
    const close = name.startsWith(wanted) ? 0 : name.includes(wanted) ? 1 : text.includes(wanted) ? 2 : 3;
    found.push([close * 1000 + gaps + path.length / 1000, path]);
  }
  return found
    .sort(([one], [other]) => one - other)
    .slice(0, most)
    .map(([, path]) => path);
}
