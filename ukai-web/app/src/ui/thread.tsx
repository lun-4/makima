import { memo, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { Item, Project, Queued, Reference, SessionAction } from "../generated/core.ts";
import type {
  BufferSnapshot,
  BuiltinAction,
  ConfigureChange,
  KeyEvent,
  KeymapEntry,
  ListPicker,
} from "../generated/makima.ts";
import { pictureOf } from "../pictures.ts";
import type { Shell } from "../shell.ts";
import { type Followed, OPENED } from "../store.ts";
import { type EditorState, ONLY, setupOf, styledOf, surface, surfaces, touch } from "../surfaces.ts";
import { Asks } from "./asks.tsx";
import { Composer } from "./composer.tsx";
import { CoreDialog } from "./dialog.tsx";
import { TextField } from "./field.tsx";
import { Decide, Dialog, Passed, Pick, type Question } from "./parts.tsx";
import { Markdown, Styled } from "./text.tsx";
import { useNames, usePicture, useShell, useView } from "./use.ts";
import { Bar, Panels, Toasts, Windows, floats, keyOf, nameOf } from "./windows.tsx";

/** With Ctrl: the browser's own ways to copy, paste, undo and reload. */
const OF_THE_BROWSER = "acrvxz";
const NEAR_END = 80;
const SHOWN_LINES = 12;
const SHOWN_CHARS = 4000;

type Tell = (act: SessionAction) => void;
/** The thread on screen, and how to do something in it. */
export type Here = { id: string; thread: Followed; tell: Tell };
type Of<Kind extends string> = Extract<Item, Record<Kind, unknown>>[Kind];

function Image({ thread, item, picture }: { thread: string; item: number; picture: number }) {
  const shell = useShell();
  const load = async () => {
    const { type, data } = await shell.picture(thread, item, picture);
    return pictureOf(type, data);
  };
  const url = usePicture(load, [shell, thread, item, picture]);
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

const MARKS = { running: "◌", done: "●", failed: "✖" };
const LOOKS = { running: "tool runs", done: "tool", failed: "tool failed" };

const ToolCall = memo(function ToolCall(props: {
  item: Of<"tool">;
  body: Followed["bodies"][string] | undefined;
  tell: Tell;
  canClick: boolean;
}) {
  const { item, body, tell, canClick } = props;
  const { call, state, lines } = item;
  const box = useRef<HTMLDivElement>(null);
  // The worker draws what a call shows, so only what comes into view is asked for. What the user
  // unfolded in it is kept for as long as it is looked at, so it stays that way out of view.
  useEffect(() => {
    const seen = box.current;
    if (!seen) return;
    const look = (is_seen: boolean) => tell({ look: { call, is_seen } });
    const watch = new IntersectionObserver(
      ([entry]) => {
        if (!entry?.isIntersecting) return;
        watch.disconnect();
        look(true);
      },
      { rootMargin: "400px" },
    );
    watch.observe(seen);
    return () => {
      watch.disconnect();
      look(false);
    };
  }, [call, tell]);
  const buffer = body && styledOf(body);
  const text = body ? body.text : lines.join("\n");
  const click = (line: number | null) => tell({ click: { call, line } });
  return (
    <div ref={box} className={LOOKS[state]}>
      <button type="button" className="quiet head" disabled={!canClick} onClick={() => click(null)}>
        <span className="mark">{MARKS[state]}</span> <strong>{item.name}</strong> <span>{item.header}</span>
      </button>
      {buffer ? (
        <Buffer buffer={buffer} {...(canClick && { click })} />
      ) : (
        text && <pre className="output">{clip(text)}</pre>
      )}
    </div>
  );
});

function clip(text: string): string {
  const lines = text.split("\n");
  const shown = lines.slice(0, SHOWN_LINES).join("\n").slice(0, SHOWN_CHARS);
  return lines.length > SHOWN_LINES ? `${shown}\n… ${lines.length - SHOWN_LINES} more lines` : shown;
}

/** {text} with the text that plugins draw for each of its intent tokens, which {references} has in bytes. */
function plain(text: string, references: Array<Reference> = []): string {
  if (references.length === 0) {
    return text;
  }
  const bytes = new TextEncoder().encode(text);
  const decoder = new TextDecoder();
  let at = 0;
  let shown = "";
  for (const reference of references) {
    shown += decoder.decode(bytes.subarray(at, reference.start)) + reference.text;
    at = reference.end;
  }
  return shown + decoder.decode(bytes.subarray(at));
}

function Writer({ name }: { name: string | null }) {
  return name ? <div className="writer">{name}</div> : null;
}

const Entry = memo(function Entry(props: { thread: string; at: number; item: Exclude<Item, { tool: unknown }> }) {
  const { thread, at, item } = props;
  if ("user" in item) {
    return (
      <div className="user">
        {Array.from({ length: item.user.pictures }, (_, picture) => (
          <Image key={picture} thread={thread} item={at} picture={picture} />
        ))}
        <div className="pre">{plain(item.user.text, item.user.references)}</div>
      </div>
    );
  }
  if ("agent" in item) {
    return (
      <>
        <Writer name={item.agent.writer} />
        <Markdown text={item.agent.text} />
      </>
    );
  }
  if ("thinking" in item) {
    return (
      <details className="thinking">
        <summary>{item.thinking.writer ?? "Thinking"}</summary>
        <Markdown text={item.thinking.text} />
      </details>
    );
  }
  if ("system_note" in item) {
    const [first, ...rest] = item.system_note.text.split("\n");
    return (
      <details className="system-note">
        <summary>{first}</summary>
        <div className="pre">{rest.join("\n").trim()}</div>
      </details>
    );
  }
  // The page does not ask for them.
  if ("milestone" in item) return null;
  const { text, is_error } = item.note;
  return <p className={is_error ? "problem pre" : "note pre"}>{text}</p>;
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

/** Lets plugins read where the conversation is scrolled to, and move it. */
function useWishes({ thread, tell }: Here, scroller: { current: HTMLElement | null }, follows: { current: boolean }): void {
  const wishes = thread.surfaces["view"];
  useEffect(() => {
    const box = scroller.current;
    if (!box) return;
    const line = lineOf(box);
    const lines = (pixels: number) => Math.min(0xffff, Math.max(0, Math.round(pixels / line)));
    for (const [id, wish] of surfaces(thread, "view")) {
      if (wish.type !== "save") {
        const top = wish.type === "follow" ? box.scrollHeight : wish.scroll_top * line;
        box.scrollTop = Math.min(box.scrollHeight, top);
        follows.current = isNearEnd(box);
      }
      const view = {
        scroll_top: lines(box.scrollTop),
        line_count: lines(box.scrollHeight),
        height: lines(box.clientHeight),
        auto_scroll: follows.current,
      };
      tell(touch("view", id, view));
    }
  }, [wishes, tell]);
}

/** Plugins wrap text and place windows by how much fits. */
function useSize(column: { current: HTMLElement | null }, cell: { current: HTMLElement | null }): void {
  const shell = useShell();
  useLayoutEffect(() => {
    const [box, letters] = [column.current, cell.current];
    if (!box || !letters) return;
    const measure = () => {
      const { width, height } = letters.getBoundingClientRect();
      if (!width || !height) return;
      const { paddingLeft, paddingRight } = getComputedStyle(box);
      const room = box.clientWidth - Number.parseFloat(paddingLeft) - Number.parseFloat(paddingRight);
      const cells = (pixels: number, one: number) => Math.min(0xffff, Math.max(1, Math.floor(pixels / one)));
      const of = width / (letters.textContent?.length || 1);
      shell.act({ resize: { width: cells(room, of), height: cells(innerHeight, height) } });
    };
    const watch = new ResizeObserver(measure);
    watch.observe(box);
    addEventListener("resize", measure);
    measure();
    return () => {
      watch.disconnect();
      removeEventListener("resize", measure);
    };
  }, [shell]);
}

function Conversation({ here }: { here: Here }) {
  const { id, thread, tell } = here;
  const scroller = useRef<HTMLDivElement>(null);
  const follows = useRef(true);
  const sizes = useRef("");
  const { first, items, bodies, live, status, asks, link } = thread;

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
  useWishes(here, scroller, follows);
  const column = useRef<HTMLDivElement>(null);
  const cell = useRef<HTMLSpanElement>(null);
  useSize(column, cell);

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
      <div ref={column} className="column" aria-live="polite">
        {first > 0 && (
          <button type="button" className="quiet" onClick={() => tell("earlier")}>
            Show earlier messages
          </button>
        )}
        {items.map((item, index) => {
          const at = first + index;
          if (!("tool" in item)) return <Entry key={at} thread={id} at={at} item={item} />;
          const { call } = item.tool;
          return (
            <ToolCall key={call} item={item.tool} body={bodies[call]} tell={tell} canClick={link !== "read_only"} />
          );
        })}
        {live.thinking && !live.text && (
          <div className="thinking">
            <Writer name={live.thinker} />
            <Markdown text={live.thinking} />
          </div>
        )}
        {live.text && (
          <>
            <Writer name={live.writer} />
            <Markdown text={live.text} />
          </>
        )}
        {live.coming.map((name, index) => (
          <div key={index} className="tool runs">
            <span className="mark">{MARKS.running}</span> <strong>{name}</strong>
          </div>
        ))}
        {live.retry && <p className="note">{live.retry}</p>}
        {status.is_working && !asks.length && <p className="works">Working</p>}
        {status.failure && (
          <p className="problem pre" role="alert">
            {status.failure}
          </p>
        )}
      </div>
      <span ref={cell} className="cell" aria-hidden="true">
        MMMMMMMMMM
      </span>
    </div>
  );
}

function Waiting(props: { queued: Queued; isMoving: boolean; tell: Tell }) {
  const { isMoving, tell } = props;
  const { id, text, pictures, goes_in } = props.queued;
  const about = [goes_in, pictures > 0 && `images: ${pictures}`].filter(Boolean).join(", ");
  return (
    <li>
      <div>
        <span className="pre">{text}</span>
        <span className="dim">{about}</span>
      </div>
      <button
        type="button"
        disabled={isMoving}
        aria-label={`Edit: ${text}`}
        onClick={() => tell({ edit_queued: { id } })}
      >
        Edit
      </button>
      <button
        type="button"
        className="bad"
        disabled={isMoving}
        aria-label={`Delete: ${text}`}
        onClick={() => tell({ delete_queued: { id } })}
      >
        Delete
      </button>
    </li>
  );
}

/** Right above the field, where the conversation does not move it away. */
function Queue({ here: { thread, tell } }: { here: Here }) {
  const { sending, queued, is_moving } = thread.waiting;
  if (!sending.length && !queued.length) return null;
  return (
    <ul className="queue" aria-label="Waiting">
      {queued.map((entry) => (
        <Waiting key={entry.id} queued={entry} isMoving={is_moving} tell={tell} />
      ))}
      {sending.map((text, index) => (
        <li key={index}>
          <div>
            <span className="pre">{text}</span>
            <span className="dim">on its way</span>
          </div>
        </li>
      ))}
    </ul>
  );
}

function PluginPicker({ here, picker }: { here: Here; picker: ListPicker }) {
  const tell = (event: Parameters<typeof touch<"picker">>[2]) => here.tell(touch("picker", picker.picker, event));
  const options = picker.items.map((item, index) => ({
    key: String(index),
    label: item.label,
    ...(item.detail && { detail: item.detail }),
    ...(item.section !== undefined && { section: item.section }),
  }));
  return (
    <Pick
      title={picker.title?.trim() || "Choose"}
      options={options}
      first={picker.cursor ?? 0}
      moved={(key) => tell({ type: "change", index: Number(key) })}
      pick={(key) => tell({ type: "choice", index: Number(key) })}
      close={() => tell({ type: "close" })}
    />
  );
}

function Menu({ here, action, close }: { here: Here; action: BuiltinAction; close: () => void }) {
  const { thread, tell } = here;
  const { config, modes, models, thinking } = setupOf(thread);
  const configure = (change: ConfigureChange) => {
    close();
    tell({ configure: change });
  };
  switch (action) {
    case "model_picker": {
      const now = config?.model.id;
      const options = models.map(({ model, provider_name, tier }) => ({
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
    case "mode_menu": {
      const options = modes.map(({ id, label }) => ({ key: id, label, chosen: id === config?.mode.id }));
      return <Pick title="Mode" options={options} pick={(id) => configure({ type: "mode", id })} close={close} />;
    }
    case "thinking_menu": {
      const options = thinking.map(({ setting, label, is_chosen }) => ({
        key: String(setting),
        label,
        chosen: is_chosen,
      }));
      const pick = (key: string) => {
        const choice = thinking.find(({ setting }) => String(setting) === key);
        if (choice) configure({ type: "model", selection: { thinking: choice.setting }, save: "nothing" });
      };
      return <Pick title="Thinking" options={options} pick={pick} close={close} />;
    }
    case "permission_menu": {
      const yolo = thread.setup.allows_everything;
      const options = [
        { key: "ask", label: "Ask before a tool runs", chosen: !yolo },
        { key: "yolo", label: "Allow everything", detail: "in this thread", chosen: yolo },
      ];
      const pick = (key: string) => configure({ type: "yolo", enabled: key === "yolo" });
      return <Pick title="Permissions" options={options} pick={pick} close={close} />;
    }
    case "help": {
      const options = (surface(thread, "keymaps") ?? []).filter(callsBack).map(({ id, key, desc, plugin }) => ({
        key: String(id),
        label: desc || nameOf(key),
        detail: desc ? nameOf(key) : plugin,
      }));
      const pick = (id: string) => {
        close();
        tell(touch("keymaps", ONLY, { type: "run", id: Number(id) }));
      };
      return <Pick title="Keys of plugins" options={options} pick={pick} close={close} />;
    }
    case "tasks": {
      const options = thread.agents.map(({ id, name }, index) => ({
        key: id,
        label: index ? name || id : "Main",
        chosen: id === thread.shown,
      }));
      const pick = (agent: string) => {
        close();
        tell({ agent: { agent } });
      };
      return <Pick title="Agents" options={options} pick={pick} close={close} />;
    }
    default:
      return null;
  }
}

/** Opens what a worker would open in `$EDITOR`. */
function Editor({ here, id, editor }: { here: Here; id: number; editor: EditorState }) {
  const { file_name, field, is_saving, is_unsaved, asks_to_discard, problem, earlier } = editor;
  const close = () => here.tell(touch("editor", id, { type: "close" }));
  const save = () => here.tell(touch("editor", id, { type: "save" }));
  const discard = () => here.tell(touch("editor", id, { type: "discard" }));
  // The browser asks before it closes or reloads the page.
  const wouldLose = is_unsaved || earlier.length > 0;
  useEffect(() => {
    if (!wouldLose) return;
    const ask = (event: BeforeUnloadEvent) => event.preventDefault();
    addEventListener("beforeunload", ask);
    return () => removeEventListener("beforeunload", ask);
  }, [wouldLose]);
  return (
    <Dialog title={editor.path ?? file_name} close={close} wide>
      <TextField
        field={field}
        write={(written) => here.tell(touch("editor", id, { type: "write", ...written }))}
        className="editor"
        data-first
        spellCheck={false}
        readOnly={is_saving}
        aria-label={file_name}
        onKeyDown={(event) => {
          if (event.key === "s" && (event.ctrlKey || event.metaKey)) {
            event.preventDefault();
            save();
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
      {asks_to_discard && (
        <p className="problem" role="alert">
          What you wrote is not saved.{" "}
          <button type="button" className="bad" onClick={discard}>
            Throw it away
          </button>
        </p>
      )}
      <Decide close={close} yes={is_saving ? "Saving…" : "Save"} go={save} disabled={is_saving} />
    </Dialog>
  );
}

/** What is known of the link, and what to do about a folder that is gone. */
function Trouble({ here: { id, thread }, ask }: { here: Here; ask: (question: Question) => void }) {
  const { link } = thread;
  const info = useView(({ threads }) => threads.find((other) => other.id === id));
  const project = useView(({ projects }) => projects.find((other) => other.id === info?.project));
  const lost = typeof link === "object" ? link.lost : undefined;
  if (lost) {
    return (
      <p className="trouble" role="alert">
        {info ? (
          <>
            Not connected
            <Passed since={lost.since} />: {lost.reason}. The thread goes on by itself, and this page catches up.
          </>
        ) : (
          lost.reason
        )}
      </p>
    );
  }
  if (link !== "read_only" || !info) return null;
  return (
    <div className="trouble" role="alert">
      <p>
        The folder {info.cwd} is gone, so nothing can run here. You can still read everything.
      </p>
      {project && <Remedy machine={info.machine} project={project} ask={ask} />}
    </div>
  );
}

export function relocation(shell: Shell, machine: string, { id, name, path }: Project): Question {
  return {
    title: `Where is ${name} now?`,
    text: [`Its folder on ${machine}:`],
    input: path,
    yes: "Relocate",
    then: (path) => void shell.do("_ukai/projects/relocate", { project: id, path }, `${name} is at ${path}`),
  };
}

function Remedy(props: { machine: string; project: Project; ask: (question: Question) => void }) {
  const { machine: to, project, ask } = props;
  const shell = useShell();
  const name = useNames();
  if (project.machine === to) {
    return (
      <button type="button" onClick={() => ask(relocation(shell, name(to), project))}>
        Relocate the project
      </button>
    );
  }
  if (!project.copies.some((copy) => copy.machine === to)) return null;
  const again = () =>
    shell.do("_ukai/transfer/start", { project: project.id, to, from: null }, "Copying the project again");
  return (
    <button type="button" onClick={() => void again()}>
      Copy the project again
    </button>
  );
}

/** What plugins say about their keys, for example while one of them has a mode of its own. */
function Hints({ thread }: { thread: Followed }) {
  const spans = surface(thread, "hints")?.flatMap((entry) => entry.spans) ?? [];
  if (!spans.length) return null;
  return (
    <p className="hints">
      <Styled line={{ spans: spans.map(([text, named]) => ({ text, style: { named } })) }} />
    </p>
  );
}

/** Whether a function of the plugin runs on the key. A moved action or a released default is the screen's own. */
function callsBack({ rhs }: KeymapEntry): boolean {
  return rhs === undefined || rhs.type === "callback";
}

/** The same key, whichever of its two ways a capital letter is written in. The core knows this too,
 * but the browser has to hear at once whether the key is taken. */
function sameKey({ code, ctrl, alt, shift }: KeyEvent): string {
  const letter = typeof code === "object" && "char" in code ? code.char : undefined;
  const small = letter?.toLowerCase();
  const held = shift || (letter !== undefined && letter !== small);
  return JSON.stringify([small ?? code, Boolean(ctrl), Boolean(alt), Boolean(held)]);
}

/** A plugin's key works wherever the focus is, but a letter that is typed stays a letter. */
function useKeymaps({ thread, tell }: Here, isCovered: boolean): void {
  const keymaps = surface(thread, "keymaps");
  const isOff = isCovered || thread.link !== "ready";
  useEffect(() => {
    if (!keymaps || isOff) return;
    const press = (event: globalThis.KeyboardEvent) => {
      const key = keyOf(event);
      if (!key || event.defaultPrevented || event.isComposing) return;
      const types = event.target instanceof HTMLTextAreaElement || event.target instanceof HTMLInputElement;
      if (key.ctrl && !key.alt && OF_THE_BROWSER.includes(event.key)) return;
      const isPlain = !key.ctrl && !key.alt && !(typeof key.code === "object" && "f" in key.code);
      const wanted = sameKey(key);
      const found = keymaps.find((entry) => callsBack(entry) && sameKey(entry.key) === wanted);
      if ((types && isPlain) || !found) return;
      tell(touch("keymaps", ONLY, { type: "run", id: found.id }));
      event.preventDefault();
      event.stopPropagation();
    };
    // Before the input gets it.
    addEventListener("keydown", press, true);
    return () => removeEventListener("keydown", press, true);
  }, [keymaps, isOff, tell]);
}

/** What lies above the thread: one thing of a plugin, or a menu that the user opened. */
function Above({ here, own, close }: { here: Here; own: BuiltinAction | undefined; close: () => void }) {
  const { thread, tell } = here;
  const menu = surface(thread, "menu");
  return (
    <>
      <Windows here={here} />
      {surfaces(thread, "picker").map(([id, picker]) => (
        <PluginPicker key={id} here={here} picker={picker} />
      ))}
      {menu && <Menu here={here} action={menu.action} close={() => tell(touch("menu", ONLY, { type: "close" }))} />}
      {own && <Menu here={here} action={own} close={close} />}
      {surfaces(thread, "editor").map(([id, editor]) => (
        <Editor key={id} here={here} id={id} editor={editor} />
      ))}
    </>
  );
}

function useTitle(title: string): void {
  useEffect(() => {
    document.title = title ? `ukai - ${title}` : "ukai";
    return () => {
      document.title = "ukai";
    };
  }, [title]);
}

/** Follows the thread for as long as it is on screen. */
export function ThreadView({ id, back, ask }: { id: string; back: () => void; ask: (question: Question) => void }) {
  const shell = useShell();
  const name = useNames();
  const thread = useView(({ opened }) => opened[id]) ?? OPENED;
  const info = useView(({ threads }) => threads.find((other) => other.id === id));
  const project = useView(({ projects }) => projects.find((other) => other.id === info?.project)?.name);
  const [own, setOwn] = useState<BuiltinAction>();
  const [isChoosing, setChoosing] = useState(false);
  const tell = useCallback((act: SessionAction) => shell.tell(id, act), [shell, id]);
  const here = { id, thread, tell };
  useEffect(() => {
    shell.act({ open: { thread: id } });
    return () => shell.leave(id);
  }, [shell, id]);
  const windows = surfaces(thread, "window").filter(([, window]) => floats(window));
  const covers = (["picker", "menu", "editor"] as const).flatMap((name) => surfaces<typeof name>(thread, name));
  const isCovered = own !== undefined || isChoosing || windows.length + covers.length > 0;
  useEffect(() => tell({ cover: { is_covered: isCovered } }), [tell, isCovered]);
  useKeymaps(here, isCovered || thread.dialog !== null);
  const title = thread.title || info?.title || "Thread";
  useTitle(surface(thread, "title") || title);
  const { agents, shown, link } = thread;
  const at = agents.findIndex((agent) => agent.id === shown);
  const isReadOnly = link === "read_only";
  // It comes up by itself, and takes the keys neither from a message nor from what is above it.
  const waits = thread.dialog?.kind === "plan" && (isCovered || thread.answers === "writing");
  return (
    <section className="thread" aria-label={title}>
      <header className="top">
        <button type="button" className="quiet back" aria-label="Back to the threads" onClick={back}>
          ‹
        </button>
        <div className="title">
          <h1 dir="auto">{title}</h1>
          <span className="dim">{[project, info && name(info.machine)].filter(Boolean).join(" on ")}</span>
        </div>
        {agents.length > 1 && (
          <button type="button" className="quiet" onClick={() => setOwn("tasks")}>
            {at > 0 ? agents[at]?.name || "Agent" : `${agents.length} agents`}
          </button>
        )}
        {link === "ready" && (
          <button type="button" className="quiet" onClick={() => tell("rewind")}>
            Go back
          </button>
        )}
        {link === "ready" && setupOf(thread).config?.mode.plan_path && (
          <button type="button" className="quiet" onClick={() => tell("plan")}>
            Plan
          </button>
        )}
        {surface(thread, "keymaps") && (
          <button type="button" className="quiet" onClick={() => setOwn("help")}>
            Keys
          </button>
        )}
      </header>
      <Bar here={here} row="top" />
      <Trouble here={here} ask={ask} />
      <div className="toasts">
        <Toasts here={here} />
      </div>
      {link === "opening" && !thread.items.length && <p className="note">Opening the thread…</p>}
      <Conversation key={shown} here={here} />
      <Asks here={here} />
      {!isReadOnly && <Queue here={here} />}
      {waits && (
        <p className="note" role="status">
          The plan is complete. Pause, and you can decide about it.
        </p>
      )}
      {thread.dialog && !waits && <CoreDialog key={thread.dialog.id} here={here} dialog={thread.dialog} />}
      <Hints thread={thread} />
      <Panels here={here} />
      {!isReadOnly && <Composer here={here} choose={setChoosing} />}
      <Bar here={here} row="bottom" />
      <Above here={here} own={own} close={() => setOwn(undefined)} />
    </section>
  );
}