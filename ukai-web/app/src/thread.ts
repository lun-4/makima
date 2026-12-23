// A thread as this page follows it: its journal, what happens right now, and everything that its
// worker shows or asks. The link may go and come back. Until then the page keeps what it has.

import { updated } from "./buffer.ts";
import type { Daemon } from "./daemon.ts";
import look from "./generated/look.json" with { type: "json" };
import {
  type Admitted,
  ANSWERED,
  APPEARANCE,
  ASK_WITHDRAWN,
  AUTH_REQUIRED,
  type AgentId,
  type AgentView,
  type Answered,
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
  type CommandInfo,
  type CommandNewsParams,
  type CommandOutcome,
  type CompletionItem,
  type CompletionUpdate,
  type ConfigState,
  type Configured,
  type ConfigureChange,
  type ContentBlock,
  type Effort,
  FILES_CANCEL,
  FILES_COMPLETE,
  FILES_LIST,
  type FilesCompletion,
  type FilesList,
  type FrontendParams,
  type InputState,
  JOURNAL,
  JOURNAL_SAVED,
  JOURNAL_START,
  type JournalEvent,
  type JournalSaved,
  type JournalStart,
  type ListPicker,
  MODELS_LIST,
  MODELS_REFRESH,
  MODES_LIST,
  type ModeInfo,
  type ModeList,
  type ModelEntry,
  type ModelList,
  NO_CLIENT_ATTACHED_CODE,
  type OpenEditor,
  PICKER_EVENT,
  type PermissionParams,
  type PermissionResult,
  type PickerResult,
  QUESTION,
  QUEUE_REMOVE,
  type QueueEntryId,
  type QuestionParams,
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
  SUBSCRIBE,
  type SessionEventParams,
  type SessionRequest,
  type SessionState,
  type SessionView,
  type SubscribeResult,
  type ThinkingConfig,
  type ThinkingSetting,
  TOAST,
  TOAST_EVENT,
  TOOL_BODY,
  TOOL_BUF,
  TOOL_BUF_RESYNC,
  TOOL_CLICK,
  TOOL_HEADERS,
  TOOL_REDRAWN,
  type ToastSnapshot,
  type ToolBody,
  type ToolBufUpdate,
  type ToolClickTarget,
  type ToolHeaders,
  type ToolRedrawn,
  UI_ACTION,
  type UiAction,
  VIEWS,
  WIN_COMMAND,
  WIN_EVENT,
  WIN_OPEN,
  WIN_RESYNC,
  WIN_UPDATE,
  type WindowCommandParams,
  type WindowConfig,
  type WindowEvent,
  type WindowOpen,
  type WindowUpdate,
  type Withdrawn,
} from "./generated/makima.ts";
import type { Records, StartedThread, ThreadInfo } from "./generated/ukai.ts";
import { Cursor, Journal, type JournalRecord } from "./journal.ts";
import { LOST, type Reply, Rpc, RpcError, textOf } from "./rpc.ts";
import { Store } from "./store.ts";

const WAITS_MS = [250, 500, 1000, 2000, 3000];
const FILES_PER_ANSWER = 2000;
const MOST_FILES = 20_000;
const NOT_HERE = "the web client cannot do that";

export type Ask = { key: string; from: string | undefined; reply: Reply } & (
  | { kind: "permission"; params: PermissionParams }
  | { kind: "question"; params: QuestionParams }
  | { kind: "login" }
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
  | { kind: "picker"; picker: ListPicker; reply: Reply }
  | { kind: "models" | "modes" | "thinking" | "permissions" | "agents" };

export type Choice = { label: string; insert: string; detail?: string; descend?: boolean };

function keyOf(ask: AnswerKey): string {
  return `${ask.agent_id} ${ask.ask_id}`;
}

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
  tools = new Map<string, Tool>();
  inputs = new Map<AgentId, InputState>();
  configs = new Map<AgentId, ConfigState["config"]>();
  state: SessionState | undefined;
  asks: Ask[] = [];
  /** Who answered what was on screen a moment ago. */
  answered = "";
  windows: Window[] = [];
  menu: Menu | undefined;
  editor: { file: OpenEditor; reply: Reply } | undefined;
  toasts: ToastSnapshot["entries"] = [];
  bars: BarSnapshot["items"] = [];
  commands: CommandInfo[] = [];
  modes: ModeInfo[] = [];
  models: ModelEntry[] = [];
  context = { size: 0, window: 0 };
  cost = 0;
  /** The user asked for another thread in a command. */
  wants: "new" | { thread: string } | undefined;
  files: string[] = [];
  completion: { question: number; items: CompletionItem[] } = { question: 0, items: [] };
  #walk: { id: number; dir: string } | undefined;
  #walks = 0;
  #completions = 0;
  #cursor = new Cursor();
  #rpc: Rpc | undefined;
  /** Prompts that the worker did not confirm yet, by request. */
  #sent = new Map<number, string>();
  #left = false;
  #wake: (() => void) | undefined;
  #toldViews = "";

  constructor(daemon: Daemon, info: ThreadInfo) {
    super();
    this.daemon = daemon;
    this.id = info.id;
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

  leave(): void {
    this.#left = true;
    this.#wake?.();
    this.#rpc?.close();
  }

  nudge(): void {
    this.#wake?.();
  }

  // The link

  async #run(): Promise<void> {
    let tries = 0;
    while (!this.#left) {
      let reason: string;
      try {
        const closed = await this.#follow();
        tries = 0;
        reason = await closed;
      } catch (error) {
        reason = textOf(error);
      }
      if (this.#left) return;
      this.lost = { since: this.lost?.since ?? Date.now(), reason };
      // Whatever was asked is void, and comes again.
      this.asks = [];
      this.menu = undefined;
      this.editor = undefined;
      this.windows = [];
      this.#walk = undefined;
      this.changed();
      const wait = WAITS_MS[Math.min(tries++, WAITS_MS.length - 1)];
      await new Promise<void>((done) => {
        this.#wake = done;
        setTimeout(done, wait);
      });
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
      notice: (method, params) => this.#hear(method, params),
      request: (method, params, reply) => this.#asked(method, params, reply),
      closed: over,
    });
    this.#rpc = rpc;
    try {
      // From here on the connection is one to the thread's worker.
      await rpc.request("_ukai/thread/open", { machine: info.machine, thread: this.id });
      rpc.notify(APPEARANCE, look.appearance);
      const after = this.#cursor.after();
      const subscribed = await rpc.request<SubscribeResult>(SUBSCRIBE, {
        session_id: this.id,
        ...(after !== undefined && { after_ord: after, log_version: this.#cursor.logVersion }),
      });
      this.#cursor.caughtUp(subscribed.log_version, subscribed.next_ord);
    } catch (error) {
      rpc.close();
      throw error;
    }
    this.lost = undefined;
    this.ready = true;
    this.readOnly = false;
    this.#toldViews = "";
    this.#publish();
    this.changed();
    return closed;
  }

  async #read(info: ThreadInfo): Promise<void> {
    const journal = new Journal();
    let after: number | null = null;
    for (;;) {
      const page: Records = await this.daemon.ask("_ukai/threads/read", {
        machine: info.machine,
        thread: this.id,
        after_ord: after,
      });
      for (const [ord, record] of page.records) {
        journal.apply(JSON.parse(record) as JournalRecord);
        after = ord;
      }
      if (!page.more || !page.records.length) break;
    }
    this.journal = journal;
    this.#cursor = new Cursor();
    this.lost = undefined;
    this.ready = true;
    this.readOnly = true;
    this.changed();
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
      this.#wake = look;
      look();
    });
  }

  #ask<T>(method: string, params: object): Promise<T> {
    if (!this.#rpc || this.lost) return Promise.reject(new Error("not connected"));
    return this.#rpc.request<T>(method, params);
  }

  #tell(method: string, params: object): void {
    if (!this.lost) this.#rpc?.notify(method, params);
  }

  // What the worker says

  #hear(method: string, params: unknown): void {
    switch (method) {
      case JOURNAL_START: {
        const { after_ord } = params as JournalStart;
        this.#cursor.started(after_ord);
        if (after_ord === undefined) this.journal = new Journal();
        this.live.clear();
        return;
      }
      case JOURNAL: {
        const { ord, live, record } = params as JournalEvent<JournalRecord>;
        this.#cursor.received(ord, live ?? false);
        // What was streamed is in the record now.
        for (const agent of this.journal.apply(record)) this.live.delete(agent);
        break;
      }
      case JOURNAL_SAVED:
        this.#cursor.saved((params as JournalSaved).ord);
        return;
      case SESSION_EVENT:
        this.#happened(params as SessionEventParams);
        break;
      case SESSION_INPUT: {
        const input = params as InputState;
        this.inputs.set(input.agent, input);
        if (input.status === "idle") this.live.delete(input.agent);
        break;
      }
      case SESSION_CONFIG: {
        const { agent, config } = params as ConfigState;
        this.configs.set(agent, config);
        if (config && agent === this.journal.root) {
          this.context.window = config.model.context_window;
        }
        break;
      }
      case SESSION_STATE:
        this.state = params as SessionState;
        break;
      case SESSION_ADMITTED: {
        const { outcome, request } = params as Admitted;
        this.#sent.delete(request as number);
        if ("refused" in outcome) this.daemon.say(outcome.refused, true);
        break;
      }
      case ANSWERED: {
        const { ask, client } = params as Answered;
        if (this.#drop(ask)) this.answered = `answered on ${client}`;
        break;
      }
      case ASK_WITHDRAWN:
        this.#drop((params as Withdrawn).ask);
        break;
      case WIN_OPEN: {
        const { win, config, buffer, size } = params as WindowOpen;
        const others = this.windows.filter((window) => window.win !== win);
        this.windows = [...others, { win, config, buffer, size, cursor: undefined }];
        break;
      }
      case WIN_UPDATE: {
        const { win, update } = params as WindowUpdate;
        this.#window(win, (window) => {
          const buffer = updated(window.buffer, update);
          if (!buffer) this.#tell(WIN_RESYNC, { win });
          return buffer ? { ...window, buffer } : window;
        });
        break;
      }
      case WIN_COMMAND:
        this.#command(params as WindowCommandParams);
        break;
      case UI_ACTION:
        this.#act(params as UiAction);
        break;
      case BAR:
        this.bars = (params as BarSnapshot).items;
        break;
      case TOAST:
        this.toasts = (params as ToastSnapshot).entries;
        break;
      case COMMANDS_LIST:
        this.commands = (params as { commands: CommandInfo[] }).commands;
        break;
      case COMMANDS_NEWS: {
        const { news } = params as CommandNewsParams;
        if (news.type === "ran") this.#outcome(news.outcome);
        else if (news.type === "failed") this.daemon.say(news.message, true);
        break;
      }
      case COMMANDS_COMPLETE_UPDATE: {
        const { completion, question, items } = params as CompletionUpdate;
        if (completion === this.#completions && question === this.completion.question) {
          this.completion = { question, items };
        }
        break;
      }
      case MODES_LIST:
        this.modes = (params as ModeList).modes;
        break;
      case MODELS_LIST:
        this.models = (params as ModelList).models;
        break;
      case TOOL_BUF: {
        const { id, agent, part, update } = params as ToolBufUpdate;
        const tool = this.tool(id);
        if (part === "header") break;
        const buffer = updated(tool.live, update);
        if (buffer) tool.live = buffer;
        else this.#tell(TOOL_BUF_RESYNC, { session_id: this.id, id, ...(agent && { agent }) });
        break;
      }
      case TOOL_REDRAWN: {
        const { id, body } = params as ToolRedrawn;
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
        const tool = this.tool(event.id);
        if (event.annotation) tool.annotation = event.annotation;
        return;
      }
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
      case "turn_outcome": {
        const outcome = event.outcome as { error?: string; message?: string } | string;
        const text = typeof outcome === "object" ? (outcome.error ?? outcome.message) : undefined;
        if (text) this.daemon.say(text, true);
        return;
      }
      default:
        return;
    }
  }

  // What the worker asks

  #asked(method: string, params: unknown, reply: Reply): void {
    switch (method) {
      case SESSION_REQUEST_PERMISSION: {
        const permission = params as PermissionParams;
        const { ask, subagent } = permission._meta;
        const from = subagent?.name;
        this.#show({ kind: "permission", key: keyOf(ask), from, params: permission, reply });
        break;
      }
      case QUESTION: {
        const question = params as QuestionParams;
        const from = question.subagent?.name;
        this.#show({ kind: "question", key: keyOf(question.ask), from, params: question, reply });
        break;
      }
      case AUTH_REQUIRED: {
        const { ask } = params as { ask: AnswerKey };
        this.#show({ kind: "login", key: keyOf(ask), from: undefined, reply });
        break;
      }
      case COMMANDS_FRONTEND:
        this.#frontend((params as FrontendParams).request, reply);
        break;
      case UI_ACTION:
        this.#act(params as UiAction, reply);
        break;
      default:
        reply.error(-32601, NOT_HERE);
        return;
    }
    this.changed();
  }

  #show(ask: Ask): void {
    this.asks = [...this.asks.filter((other) => other.key !== ask.key), ask];
    this.answered = "";
  }

  answer(ask: Ask, result: PermissionResult | { answer: unknown }): void {
    ask.reply.result(result);
    this.asks = this.asks.filter((other) => other !== ask);
    this.changed();
  }

  #frontend(request: FrontendParams["request"], reply: Reply): void {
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

  #act(action: UiAction, reply?: Reply): void {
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
        if (reply) this.editor = { file: action, reply };
        return;
      case "win_save_view":
        reply?.result({ scroll_top: 0, line_count: 0, height: 0, auto_scroll: true });
        return;
      case "win_rest_view":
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
  async #session(request: SessionRequest, reply: Reply): Promise<void> {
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
          const thread = {
            machine,
            project,
            cwd: project ? null : cwd,
            model: null,
            prompt: request.prompt ?? null,
            from: null,
            confirmed: false,
          };
          const started = await this.daemon.ask<StartedThread>("_ukai/threads/start", { thread });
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
          await this.daemon.ask("_ukai/threads/delete", { machine, thread: request.id });
          reply.result(true);
          return;
        default:
          reply.error(SESSION_REFUSED_CODE, NOT_HERE);
      }
    } catch (error) {
      reply.error(SESSION_REFUSED_CODE, textOf(error));
    }
  }

  // What the user does

  prompt(blocks: ContentBlock[]): void {
    const agent = this.shown;
    if (!this.#rpc || this.lost) return this.daemon.say("not connected", true);
    const { id, answer } = this.#rpc.ask(SESSION_PROMPT, {
      sessionId: this.id,
      prompt: blocks,
      _meta: { when: "join", origin: "user", draws: false, ...(agent && { agent }) },
    });
    const text = blocks.map((block) => (block.type === "text" ? block.text : "")).join("");
    this.#sent.set(id, text);
    // It is answered when the turn ends. A link that breaks before that takes nothing back, unless
    // the prompt was still on its way.
    answer.catch((error) => {
      const isLost = error instanceof RpcError && error.code === LOST;
      if (!isLost) this.daemon.complain(error);
      else if (this.#sent.has(id)) {
        this.daemon.say(`The link broke, and this may not have arrived. Look before you send it again:\n${text}`, true);
      }
    }).finally(() => this.#sent.delete(id));
  }

  async run(blocks: ContentBlock[]): Promise<void> {
    const agent = this.agent;
    try {
      const outcome = await this.#ask<CommandOutcome>(COMMANDS_RUN, {
        session_id: this.id,
        ...(agent && { agent }),
        input: blocks,
      });
      this.#outcome(outcome);
    } catch (error) {
      this.daemon.complain(error);
    }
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

  async unqueue(id: QueueEntryId): Promise<void> {
    const params = { session_id: this.id, agent: this.agent, id };
    await this.#ask(QUEUE_REMOVE, params).catch(this.daemon.complain);
  }

  async configure(change: ConfigureChange): Promise<void> {
    const params = { session_id: this.id, agent: this.agent, change };
    await this.#ask<Configured>(SESSION_CONFIGURE, params).catch(this.daemon.complain);
  }

  builtin(action: BuiltinAction): void {
    const menus: Partial<Record<BuiltinAction, "models" | "modes" | "thinking" | "permissions" | "agents">> = {
      model_picker: "models",
      mode_menu: "modes",
      thinking_menu: "thinking",
      permission_menu: "permissions",
      tasks: "agents",
    };
    const kind = menus[action];
    if (!kind) return;
    if (kind === "models") this.#tell(MODELS_REFRESH, { session_id: this.id });
    this.menu = { kind };
    this.changed();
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

  closeEditor(content?: string): void {
    const editor = this.editor;
    this.editor = undefined;
    const changed = content !== undefined && content !== editor?.file.content;
    editor?.reply.result({ exit_code: 0, ...(changed && { content }) });
    this.changed();
  }

  windowEvent(win: number, event: WindowEvent): void {
    this.#tell(WIN_EVENT, { win, event });
  }

  clickBar(handle: number): void {
    this.#tell(BAR_CLICK, { handle });
  }

  toastEvent(id: number, epoch?: number): void {
    const event = epoch === undefined ? { type: "dismissed" } : { type: "expired", epoch };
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
        this.#ask<ToolBody>(TOOL_BODY, { id, ...(agent && { agent }) }),
        this.#ask<ToolHeaders>(TOOL_HEADERS, { session_id: this.id, ids: [id] }),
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

  /** Files for an `@`: those of the thread's machine. */
  async complete(query: string): Promise<Choice[]> {
    const dir = this.cwd;
    if (/^(\/|~|\.\.?\/)/.test(query)) {
      const { candidates } = await this.#ask<FilesCompletion>(FILES_COMPLETE, { dir, query });
      return candidates.map(({ path, directory }) => ({
        label: path,
        insert: `@${path}`,
        descend: directory,
      }));
    }
    await this.#walkFiles(dir);
    return ranked(this.files, query).map((path) => ({
      label: path,
      insert: `@${path}`,
      descend: path.endsWith("/"),
    }));
  }

  async #walkFiles(dir: string): Promise<void> {
    if (this.#walk?.dir === dir) return;
    const walk = { id: ++this.#walks, dir };
    this.#walk = walk;
    this.files = [];
    const next = (): Promise<FilesList> =>
      this.#ask(FILES_LIST, { walk: walk.id, dir, limit: FILES_PER_ANSWER });
    let { paths, done } = await next();
    this.files = paths;
    const rest = async (): Promise<void> => {
      while (!done && this.files.length < MOST_FILES && this.#walk === walk) {
        ({ paths, done } = await next());
        this.files = [...this.files, ...paths];
      }
      if (!done) this.#tell(FILES_CANCEL, { walk: walk.id });
    };
    void rest().catch(() => {});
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
          const config = { ...window.config, ...rest } as WindowConfig;
          return { ...window, config };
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

/** Settings say it in a word or a number, views in an object. */
function shownThinking(setting: ThinkingSetting): ThinkingConfig {
  if (typeof setting === "number") return { kind: "budget", tokens: setting };
  if (setting === "off" || setting === "adaptive") return { kind: setting };
  return { kind: "effort", level: setting as Effort };
}

function row(thread: ThreadInfo): object {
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
