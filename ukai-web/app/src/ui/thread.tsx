import { type ReactNode, memo, useEffect, useLayoutEffect, useRef, useState } from "react";
import { plain } from "../buffer.ts";
import type { BufferSnapshot, PickerItem } from "../generated/makima.ts";
import type { ProjectInfo } from "../generated/ukai.ts";
import type { Item, Picture, Result } from "../journal.ts";
import { useStore } from "./store.ts";
import { fileOf, type Thread, type Tool } from "../thread.ts";
import { Asks } from "./asks.tsx";
import { Composer } from "./composer.tsx";
import { Dialog, Pick, type Question, useSeconds } from "./parts.tsx";
import { Markdown, Styled } from "./text.tsx";
import { Bar, Toasts, Windows, keyOf, nameOf } from "./windows.tsx";

/** With Ctrl: the browser's own ways to copy, paste and undo. */
const OF_THE_BROWSER = "acvxz";
/** How many entries are drawn at first. A long thread has thousands. */
const SHOWN = 200;
const NEAR_END = 80;

function Image({ picture: { type, data } }: { picture: Picture }) {
  const [url, setUrl] = useState<string>();
  useEffect(() => {
    // Only pixels: an SVG could hold a script.
    if (!/^image\/(png|jpeg|gif|webp)$/.test(type)) return;
    let made: string | undefined;
    try {
      const bytes = Uint8Array.from(atob(data), (char) => char.charCodeAt(0));
      made = URL.createObjectURL(new Blob([bytes], { type }));
      setUrl(made);
    } catch {
      return;
    }
    return () => URL.revokeObjectURL(made ?? "");
  }, [type, data]);
  return url ? <img src={url} alt="attached" /> : <span className="dim">[image]</span>;
}

function Buffer({ buffer, click }: { buffer: BufferSnapshot; click?: (line: number) => void }) {
  return (
    <div className="lines">
      {buffer.lines.map((line, index) => (
        <div key={index} className="row" onClick={click && (() => click(index + 1))}>
          <Styled line={line} />
          {"\u200b"}
        </div>
      ))}
    </div>
  );
}

function summary(input: unknown): string {
  if (typeof input !== "object" || !input) return "";
  const first = Object.values(input).find((value) => typeof value === "string");
  return typeof first === "string" ? (first.split("\n")[0] ?? "") : "";
}

function ToolCall(props: {
  thread: Thread;
  item: Extract<Item, { kind: "tool" }>;
  tool: Tool;
  result: Result | undefined;
}) {
  const { thread, item, tool, result } = props;
  const box = useRef<HTMLDivElement>(null);
  const done = result !== undefined;
  const { lost, readOnly } = thread;
  // What a finished call shows is drawn by the worker, so only what comes into view is asked for.
  useEffect(() => {
    const seen = box.current;
    if (!done || !seen || readOnly || lost) return;
    const watch = new IntersectionObserver(
      ([entry]) => {
        if (entry?.isIntersecting) thread.want(item.id);
      },
      { rootMargin: "400px" },
    );
    watch.observe(seen);
    return () => watch.disconnect();
  }, [thread, item.id, done, readOnly, lost]);
  const body = done ? tool.body : (tool.live ?? tool.body);
  const text = done ? result.content : tool.output;
  const mark = done ? (result.is_error ? "✖" : "●") : "◌";
  return (
    <div ref={box} className={result?.is_error ? "tool failed" : done ? "tool" : "tool runs"}>
      <button
        type="button"
        className="quiet head"
        disabled={!done || readOnly}
        onClick={() => thread.clickTool(item.id, "header")}
      >
        <span className="mark">{mark}</span> <strong>{item.name}</strong>{" "}
        <span>{tool.header ?? summary(item.input)}</span>
        {tool.annotation && <span className="dim"> {tool.annotation}</span>}
      </button>
      {body && body.lines.some((line) => plain(line)) ? (
        <Buffer
          buffer={body}
          {...(done && !readOnly && { click: (line: number) => thread.clickTool(item.id, { body: line }) })}
        />
      ) : (
        text && <pre className="output">{clip(text)}</pre>
      )}
    </div>
  );
}

function clip(text: string): string {
  const lines = text.split("\n");
  const most = 12;
  const shown = lines.slice(0, most).join("\n").slice(0, 4000);
  return lines.length > most ? `${shown}\n… ${lines.length - most} more lines` : shown;
}

function Writer({ name }: { name: string | undefined }) {
  return name ? <div className="writer">{name}</div> : null;
}

const Entry = memo(function Entry({ item, writer }: { item: Exclude<Item, { kind: "tool" }>; writer?: string | undefined }) {
  switch (item.kind) {
    case "user":
      return (
        <div className="user">
          {item.pictures.map((picture, index) => (
            <Image key={index} picture={picture} />
          ))}
          <div className="pre">{item.text}</div>
        </div>
      );
    case "agent":
      return (
        <>
          <Writer name={writer} />
          <Markdown text={item.text} />
        </>
      );
    case "thinking":
      return (
        <details className="thinking">
          <summary>{writer ?? "Thinking"}</summary>
          <Markdown text={item.text} />
        </details>
      );
    case "note":
      return <p className="note pre">{item.text}</p>;
  }
});

function isNearEnd(box: HTMLElement): boolean {
  return box.scrollHeight - box.scrollTop - box.clientHeight < NEAR_END;
}

function sizeOf(box: HTMLElement): string {
  return `${box.scrollHeight} ${box.clientHeight}`;
}

/** How high a line of text is, for plugins that count in lines. */
function lineOf(box: HTMLElement): number {
  return Number.parseFloat(getComputedStyle(box).lineHeight) || 20;
}

function Conversation({ thread, children }: { thread: Thread; children: ReactNode }) {
  const [most, setMost] = useState(SHOWN);
  const scroller = useRef<HTMLDivElement>(null);
  const follows = useRef(true);
  const sizes = useRef("");
  const agent = thread.agent;
  const items = thread.journal.items(agent);
  const live = agent ? thread.live.get(agent) : undefined;
  const failure = agent && thread.failures.get(agent);
  const shown = items.slice(-most);
  const known = new Set(items.flatMap((item) => (item.kind === "tool" ? [item.id] : [])));
  const coming = [...(live?.coming ?? [])].filter(([id]) => !known.has(id));

  useLayoutEffect(() => {
    const box = scroller.current;
    if (box && follows.current) box.scrollTop = box.scrollHeight;
  });
  useEffect(() => {
    const box = scroller.current;
    if (!box) return;
    // A phone's keyboard takes half of the room, and a picture needs some once it is there.
    const watch = new ResizeObserver(() => {
      if (follows.current) box.scrollTop = box.scrollHeight;
      sizes.current = sizeOf(box);
    });
    watch.observe(box);
    if (box.firstElementChild) watch.observe(box.firstElementChild);
    return () => watch.disconnect();
  }, []);
  useEffect(() => {
    const lines = (pixels: number, line: number) => Math.min(0xffff, Math.max(0, Math.round(pixels / line)));
    const view: Thread["view"] = {
      save: () => {
        const box = scroller.current;
        if (!box) return { scroll_top: 0, line_count: 0, height: 0, auto_scroll: true };
        const line = lineOf(box);
        return {
          scroll_top: lines(box.scrollTop, line),
          line_count: lines(box.scrollHeight, line),
          height: lines(box.clientHeight, line),
          auto_scroll: follows.current,
        };
      },
      restore: (top) => {
        const box = scroller.current;
        if (!box) return;
        box.scrollTop = Math.min(box.scrollHeight, top * lineOf(box));
        follows.current = isNearEnd(box);
      },
    };
    thread.view = view;
    return () => {
      if (thread.view === view) thread.view = undefined;
    };
  }, [thread]);

  return (
    <div
      className="conversation"
      ref={scroller}
      onScroll={({ currentTarget: box }) => {
        if (isNearEnd(box)) follows.current = true;
        // Otherwise it moved because something changed its size, and not because the user did.
        else if (sizes.current === sizeOf(box)) follows.current = false;
      }}
    >
      <div className="column" aria-live="polite">
        {items.length > most && (
          <button type="button" className="quiet" onClick={() => setMost(most + SHOWN)}>
            Show earlier messages
          </button>
        )}
        {shown.map((item) =>
          item.kind === "tool" ? (
            <ToolCall
              key={item.key}
              thread={thread}
              item={item}
              tool={thread.tool(item.id)}
              result={thread.journal.results.get(item.id)}
            />
          ) : (
            <Entry
              key={item.key}
              item={item}
              writer={
                item.kind === "agent"
                  ? thread.writer("assistant", item.generation)
                  : item.kind === "thinking"
                    ? thread.writer("thinking", item.generation)
                    : undefined
              }
            />
          ),
        )}
        {live?.thinking && !live.text && (
          <div className="thinking">
            <Markdown text={live.thinking} />
          </div>
        )}
        {live?.text && agent && (
          <>
            <Writer name={thread.writer("assistant", thread.journal.generation(agent))} />
            <Markdown text={live.text} />
          </>
        )}
        {coming.map(([id, name]) => (
          <div key={id} className="tool runs">
            <span className="mark">◌</span> <strong>{name}</strong>
          </div>
        ))}
        {live?.retry && <p className="note">{live.retry}</p>}
        {thread.works && !thread.asks.length && <p className="works">Working</p>}
        {failure && (
          <p className="problem pre" role="alert">
            {failure}
          </p>
        )}
        {children}
      </div>
    </div>
  );
}

/** Right above the field, where the conversation does not move it away. */
function Queue({ thread }: { thread: Thread }) {
  const { queue } = thread;
  if (!queue.length) return null;
  return (
    <ul className="queue" aria-label="Waiting">
      {queue.map(({ entry, text, waits }) => (
        <li key={JSON.stringify(entry.id)}>
          <div>
            <span className="pre">{text}</span>
            <span className="dim">
              {[waits, entry.type === "message" && entry.images && `images: ${entry.images}`].filter(Boolean).join(", ")}
            </span>
          </div>
          <button type="button" aria-label={`Edit: ${text}`} onClick={() => void thread.editQueued(entry.id)}>
            Edit
          </button>
          <button type="button" className="bad" aria-label={`Delete: ${text}`} onClick={() => void thread.deleteQueued(entry.id)}>
            Delete
          </button>
        </li>
      ))}
    </ul>
  );
}

function PluginPicker({ thread, menu }: { thread: Thread; menu: Extract<Thread["menu"], { kind: "picker" }> }) {
  const { picker, items, title, cursor, notify_initial, timeout_ms } = menu.picker;
  useEffect(() => {
    if (notify_initial) thread.highlight(picker, cursor ?? 0);
    if (timeout_ms === undefined) return;
    const timer = setTimeout(() => thread.closeMenu(), timeout_ms);
    return () => clearTimeout(timer);
  }, [thread, picker, notify_initial, cursor, timeout_ms]);
  const options = items.map((item: PickerItem, index) => ({
    key: String(index),
    label: item.label,
    ...(item.detail && { detail: item.detail }),
    ...(item.section !== undefined && { section: item.section }),
  }));
  return (
    <Pick
      title={title?.trim() || "Choose"}
      options={options}
      first={cursor ?? 0}
      moved={(key) => thread.highlight(picker, Number(key))}
      pick={(key) => thread.closeMenu({ type: "choice", index: Number(key) })}
      close={() => thread.closeMenu()}
    />
  );
}

function Menu({ thread }: { thread: Thread }) {
  const { menu } = thread;
  if (!menu) return null;
  if (menu.kind === "picker") return <PluginPicker key={menu.picker.picker} thread={thread} menu={menu} />;
  const close = () => thread.closeMenu();
  const config = thread.agent ? thread.configs.get(thread.agent) : undefined;
  const configure = (change: Parameters<Thread["configure"]>[0]) => {
    close();
    void thread.configure(change);
  };
  switch (menu.kind) {
    case "models": {
      const now = config?.model.id;
      const options = thread.models.map(({ model, provider_name, tier }) => ({
        key: `${model.provider}/${model.id}`,
        label: model.id,
        section: provider_name,
        ...(tier && { detail: tier }),
        chosen: model.provider === now?.provider && model.id === now.id,
      }));
      const pick = (key: string) => {
        const at = key.indexOf("/");
        const selection = { provider: key.slice(0, at), id: key.slice(at + 1) };
        configure({ type: "model", selection, save: "nothing" });
      };
      return <Pick title="Model" options={options} pick={pick} close={close} />;
    }
    case "modes": {
      const options = thread.modes.map(({ id, label }) => ({ key: id, label, chosen: id === config?.mode.id }));
      return <Pick title="Mode" options={options} pick={(id) => configure({ type: "mode", id })} close={close} />;
    }
    case "thinking": {
      const now = config?.settings.thinking;
      const all = ["off", "adaptive", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
      const options = all.map((name) => ({ key: name, label: name, chosen: name === now }));
      const pick = (key: string) => {
        const thinking = all.find((name) => name === key);
        if (thinking) configure({ type: "model", selection: { thinking }, save: "nothing" });
      };
      return <Pick title="Thinking" options={options} pick={pick} close={close} />;
    }
    case "permissions": {
      const yolo = thread.state?.yolo ?? false;
      const options = [
        { key: "ask", label: "Ask before a tool runs", chosen: !yolo },
        { key: "yolo", label: "Allow everything", detail: "in this thread", chosen: yolo },
      ];
      const pick = (key: string) => configure({ type: "yolo", enabled: key === "yolo" });
      return <Pick title="Permissions" options={options} pick={pick} close={close} />;
    }
    case "keys": {
      const options = thread.keymaps.map(({ id, key, desc, plugin }) => ({
        key: String(id),
        label: desc || nameOf(key),
        detail: desc ? nameOf(key) : plugin,
      }));
      const pick = (id: string) => {
        close();
        thread.runKeymap(Number(id));
      };
      return <Pick title="Keys of plugins" options={options} pick={pick} close={close} />;
    }
    case "agents": {
      const { journal } = thread;
      const options = journal.agents().map((agent) => ({
        key: agent,
        label: agent === journal.root ? "Main" : (journal.labels.get(agent) ?? agent),
        chosen: agent === thread.agent,
      }));
      const pick = (agent: string) => {
        thread.shown = agent === journal.root ? undefined : agent;
        close();
      };
      return <Pick title="Agents" options={options} pick={pick} close={close} />;
    }
  }
}

/** Opens what a worker would open in `$EDITOR`. */
function Editor({ thread }: { thread: Thread }) {
  const { editor } = thread;
  // The browser asks before it closes or reloads the page.
  useEffect(() => {
    const ask = (event: BeforeUnloadEvent) => {
      if (thread.hasUnsaved) event.preventDefault();
    };
    addEventListener("beforeunload", ask);
    return () => removeEventListener("beforeunload", ask);
  }, [thread]);
  if (!editor) return null;
  const { file, text, isDone, problem, earlier } = editor;
  return (
    <Dialog title={fileOf(file)} close={() => thread.closeEditor()} wide>
      <textarea
        className="editor"
        data-first
        spellCheck={false}
        value={text}
        readOnly={isDone}
        aria-label={file.file_name}
        onChange={(event) => thread.write(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "s" && (event.ctrlKey || event.metaKey)) {
            event.preventDefault();
            if (!isDone) thread.saveEditor();
          }
        }}
      />
      {problem && (
        <p className="problem" role="alert">
          {problem}
        </p>
      )}
      {earlier.map(({ name, text }, index) => (
        <details key={index} open>
          <summary>What you wrote into {name} before was not saved</summary>
          <pre>{text}</pre>
        </details>
      ))}
      <footer>
        <button type="button" onClick={() => thread.closeEditor()}>
          Cancel
        </button>
        <button type="button" className="good" disabled={isDone} onClick={() => thread.saveEditor()}>
          {isDone ? "Saving…" : "Save"}
        </button>
      </footer>
    </Dialog>
  );
}

/** What is known of the link, and what to do about a folder that is gone. */
function Trouble({ thread, ask }: { thread: Thread; ask: (question: Question) => void }) {
  const { lost, readOnly, daemon, info } = thread;
  useSeconds(lost !== undefined);
  if (lost) {
    const seconds = Math.floor((Date.now() - lost.since) / 1000);
    return (
      <p className="trouble" role="alert">
        Not connected for {seconds} s: {lost.reason}. The thread goes on by itself, and this page
        catches up.
      </p>
    );
  }
  if (!readOnly || !info) return null;
  const project = daemon.project(info.project);
  return (
    <div className="trouble" role="alert">
      <p>
        The folder {info.cwd} is gone, so nothing can run here. You can still read everything.
      </p>
      {project && <Remedy thread={thread} project={project} ask={ask} />}
    </div>
  );
}

export function relocation(thread: Thread["daemon"], project: ProjectInfo): Question {
  const { id, name, primary } = project;
  return {
    title: `Where is ${name} now?`,
    text: [`Its folder on ${thread.machine(primary.machine)}:`],
    input: primary.path,
    yes: "Relocate",
    then: (path) => void thread.tell("_ukai/projects/relocate", { project: id, path }, `${name} is at ${path}`),
  };
}

function Remedy(props: { thread: Thread; project: ProjectInfo; ask: (question: Question) => void }) {
  const { daemon, info } = props.thread;
  const { id, primary, copies } = props.project;
  if (!info) return null;
  if (primary.machine === info.machine) {
    return (
      <button type="button" onClick={() => props.ask(relocation(daemon, props.project))}>
        Relocate the project
      </button>
    );
  }
  if (!copies.some((copy) => copy.place.machine === info.machine)) return null;
  const again = () =>
    daemon.tell("_ukai/transfer/start", { project: id, to: info.machine, from: null }, "Copying the project again");
  return (
    <button type="button" onClick={() => void again()}>
      Copy the project again
    </button>
  );
}

/** What plugins say about their keys, for example while one of them has a mode of its own. */
function Hints({ thread }: { thread: Thread }) {
  const spans = thread.hints.flatMap((entry) => entry.spans);
  if (!spans.length) return null;
  return (
    <p className="hints">
      <Styled line={{ spans: spans.map(([text, named]) => ({ text, style: { named } })) }} />
    </p>
  );
}

/** A plugin's key works wherever the focus is, but a letter that is typed stays a letter. */
function useKeymaps(thread: Thread): void {
  useEffect(() => {
    const press = (event: globalThis.KeyboardEvent) => {
      const key = keyOf(event);
      if (!key || event.defaultPrevented || event.isComposing) return;
      if (thread.windows.length || thread.menu || thread.editor || thread.readOnly || thread.lost) return;
      const types = event.target instanceof HTMLTextAreaElement || event.target instanceof HTMLInputElement;
      if (key.ctrl && !key.alt && OF_THE_BROWSER.includes(event.key)) return;
      const isPlain = !key.ctrl && !key.alt && !(typeof key.code === "object" && "f" in key.code);
      if ((types && isPlain) || !thread.press(key)) return;
      event.preventDefault();
      event.stopPropagation();
    };
    // Before the input gets it.
    addEventListener("keydown", press, true);
    return () => removeEventListener("keydown", press, true);
  }, [thread]);
}

export function ThreadView(props: {
  thread: Thread;
  back: () => void;
  ask: (question: Question) => void;
}) {
  const thread = useStore(props.thread);
  useKeymaps(props.thread);
  const { daemon, journal, info } = thread;
  const title = journal.title || info?.title || "Thread";
  const project = daemon.project(info?.project)?.name;
  const place = [project, info && daemon.machine(info.machine)].filter(Boolean).join(" on ");
  const agents = journal.agents().length;
  return (
    <section className="thread" aria-label={title}>
      <header className="top">
        <button type="button" className="quiet back" aria-label="Back to the threads" onClick={props.back}>
          ‹
        </button>
        <div className="title">
          <h1>{title}</h1>
          <span className="dim">{place}</span>
        </div>
        {agents > 1 && (
          <button type="button" className="quiet" onClick={() => thread.builtin("tasks")}>
            {thread.shown ? (journal.labels.get(thread.shown) ?? "Agent") : `${agents} agents`}
          </button>
        )}
        {thread.keymaps.length > 0 && !thread.readOnly && (
          <button type="button" className="quiet" onClick={() => thread.builtin("help")}>
            Keys
          </button>
        )}
      </header>
      <Bar thread={thread} row="top" />
      <Trouble thread={thread} ask={props.ask} />
      <div className="toasts">
        <Toasts thread={thread} />
      </div>
      {!thread.ready && !thread.lost && <p className="note">Opening the thread…</p>}
      <Conversation thread={thread}>{null}</Conversation>
      <Asks thread={thread} />
      {!thread.readOnly && <Queue thread={thread} />}
      {!thread.readOnly && <Hints thread={thread} />}
      {!thread.readOnly && <Composer thread={thread} />}
      <Bar thread={thread} row="bottom" />
      <Windows thread={thread} />
      <Menu thread={thread} />
      {thread.editor && <Editor thread={thread} />}
    </section>
  );
}
