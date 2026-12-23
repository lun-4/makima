// Windows, bars and toasts of plugins, which run in the thread's worker. They are lines of styled
// text, and what the user does with them goes back as events.

import { type KeyboardEvent, type MouseEvent, useEffect, useLayoutEffect, useRef } from "react";
import type { BarSpan, KeyCode, KeyEvent } from "../generated/makima.ts";
import type { Thread, Window } from "../thread.ts";
import { useStore } from "../store.ts";
import { useSeconds } from "./parts.tsx";
import { Styled, css } from "./text.tsx";

const CODES: Record<string, KeyCode> = {
  Enter: "enter",
  Escape: "esc",
  Tab: "tab",
  Backspace: "backspace",
  Delete: "delete",
  Insert: "insert",
  ArrowUp: "up",
  ArrowDown: "down",
  ArrowLeft: "left",
  ArrowRight: "right",
  Home: "home",
  End: "end",
  PageUp: "page_up",
  PageDown: "page_down",
};

/** `undefined` for keys that a terminal does not know, such as shift alone. */
export function keyOf(event: {
  key: string;
  ctrlKey: boolean;
  altKey: boolean;
  shiftKey: boolean;
  metaKey: boolean;
}): KeyEvent | undefined {
  if (event.metaKey) return undefined;
  const held = {
    ...(event.ctrlKey && { ctrl: true }),
    ...(event.altKey && { alt: true }),
  };
  const f = /^F(\d{1,2})$/.exec(event.key);
  if (f) return { code: { f: Number(f[1]) }, ...held, ...(event.shiftKey && { shift: true }) };
  // A letter has its shift in it.
  if ([...event.key].length === 1) return { code: { char: event.key }, ...held };
  const code = CODES[event.key];
  if (!code) return undefined;
  if (code === "tab" && event.shiftKey) return { code: "back_tab", ...held };
  return { code, ...held, ...(event.shiftKey && { shift: true }) };
}

/** A key as people write it, such as `Ctrl+Y`. */
export function nameOf({ code, ctrl, alt, shift }: KeyEvent): string {
  const name = typeof code === "string" ? code.replaceAll("_", " ") : "f" in code ? `F${code.f}` : code.char;
  return [ctrl && "Ctrl", alt && "Alt", shift && "Shift", name === " " ? "Space" : name].filter(Boolean).join("+");
}

const TOUCH_KEYS: [string, string][] = [
  ["Escape", "Esc"],
  ["Tab", "Tab"],
  ["ArrowUp", "↑"],
  ["ArrowDown", "↓"],
  ["ArrowLeft", "←"],
  ["ArrowRight", "→"],
  ["Enter", "⏎"],
];
const NONE = { ctrlKey: false, altKey: false, shiftKey: false, metaKey: false };

/** A key as plugins write it in a footer, such as `q`, `Enter` or `Ctrl+S`. */
function named(label: string): KeyEvent | undefined {
  const parts = label.split("+");
  const key = parts.pop() ?? "";
  const known: Record<string, string> = { esc: "Escape", space: " ", up: "ArrowUp", down: "ArrowDown" };
  const name = known[key.toLowerCase()] ?? Object.keys(CODES).find((code) => code.toLowerCase() === key.toLowerCase());
  const held = parts.map((part) => part.toLowerCase());
  return keyOf({
    ...NONE,
    key: name ?? (held.length ? key.toLowerCase() : key),
    ctrlKey: held.includes("ctrl"),
    altKey: held.includes("alt"),
  });
}

function PluginWindow({ thread, window, top }: { thread: Thread; window: Window; top: boolean }) {
  const { win, config, buffer, size, cursor } = window;
  const room = useRef<HTMLDivElement>(null);
  const grid = useRef<HTMLDivElement>(null);
  const cell = useRef<HTMLSpanElement>(null);
  const typed = useRef<HTMLInputElement>(null);
  const { width, height } = config;

  // How many cells fit, as a terminal would tell. The worker listens to the client whose window it is.
  useLayoutEffect(() => {
    const tell = () => {
      const [around, one] = [room.current?.getBoundingClientRect(), cell.current?.getBoundingClientRect()];
      if (!around || !one || !one.width) return;
      const most = { width: Math.floor(around.width / (one.width / 10)) - 2, height: Math.floor((around.height * 0.8) / one.height) - 2 };
      const wanted = (of: typeof width, all: number) => ("abs" in of ? of.abs : Math.floor((all * of.percent) / 100));
      thread.windowEvent(win, {
        type: "resize",
        width: Math.max(1, Math.min(most.width, wanted(width, most.width))),
        height: Math.max(1, Math.min(most.height, wanted(height, most.height))),
      });
    };
    tell();
    addEventListener("resize", tell);
    return () => removeEventListener("resize", tell);
  }, [thread, win, JSON.stringify([width, height])]);

  useEffect(() => {
    if (top) grid.current?.focus();
  }, [top]);
  useEffect(() => {
    if (cursor !== undefined) grid.current?.children[cursor - 1]?.scrollIntoView({ block: "nearest" });
  }, [cursor]);

  const send = (key: KeyEvent | undefined) => key && thread.windowEvent(win, { type: "key", key });
  const press = (event: KeyboardEvent) => {
    const key = keyOf(event);
    if (!key) return;
    // Pasting is an event of its own.
    if (key.ctrl && event.key === "v") return;
    event.preventDefault();
    event.stopPropagation();
    send(key);
  };
  const click = (event: MouseEvent) => {
    const at = event.target instanceof Element ? event.target.closest("[data-row]") : null;
    const one = cell.current?.getBoundingClientRect().width;
    if (!at || !one) return;
    const col = Math.floor((event.clientX - at.getBoundingClientRect().left) / (one / 10));
    thread.windowEvent(win, { type: "click", row: Number(at.getAttribute("data-row")), col });
  };
  return (
    <div className="shade window-room" ref={room}>
      <section
        className="window"
        role="dialog"
        aria-label={config.title.trim() || "Plugin window"}
        onKeyDown={press}
        onPaste={(event) => {
          event.preventDefault();
          thread.windowEvent(win, { type: "paste", text: event.clipboardData.getData("text/plain") });
        }}
      >
        <header>
          <h2>{config.title.trim()}</h2>
          <button
            type="button"
            className="quiet"
            aria-label="Close"
            onClick={() => thread.windowEvent(win, { type: "close" })}
          >
            ✕
          </button>
        </header>
        <div
          ref={grid}
          className="grid"
          tabIndex={0}
          onClick={click}
          style={size && { width: `calc(${size.width}ch + 2px)` }}
        >
          {buffer.lines.map((line, index) => (
            <div
              key={index}
              data-row={index + 1}
              className={config.cursor_line && cursor === index + 1 ? "row at" : "row"}
            >
              <Styled line={line} />
              {"\u200b"}
            </div>
          ))}
        </div>
        <span ref={cell} className="cell" aria-hidden="true">
          MMMMMMMMMM
        </span>
        <footer className="keys">
          {config.footer.map(([key, label]) => (
            <button key={key + label} type="button" onClick={() => send(named(key))}>
              <kbd>{key}</kbd> {label}
            </button>
          ))}
          <span className="touch">
            {TOUCH_KEYS.map(([key, label]) => (
              <button key={key} type="button" aria-label={key} onClick={() => send(keyOf({ ...NONE, key }))}>
                {label}
              </button>
            ))}
            <input
              ref={typed}
              className="typing"
              aria-label="Type into the window"
              placeholder="Type here"
              autoCapitalize="off"
              autoComplete="off"
              value=""
              onKeyDown={(event) => {
                // On-screen keyboards name no key for a letter. It comes as a change.
                if (event.key === "Unidentified" || [...event.key].length === 1) event.stopPropagation();
              }}
              onChange={(event) => {
                for (const char of event.target.value) send({ code: { char } });
              }}
            />
          </span>
        </footer>
      </section>
    </div>
  );
}

export function Windows({ thread }: { thread: Thread }) {
  useStore(thread);
  const shown = thread.windows.filter((window) => window.config.visible);
  const sorted = shown.toSorted((one, other) => one.config.zindex - other.config.zindex);
  return sorted.map((window, index) => (
    <PluginWindow key={window.win} thread={thread} window={window} top={index === sorted.length - 1} />
  ));
}

function Span({ span: { kind, style } }: { span: BarSpan }) {
  let text = "";
  if (kind === "spinner") text = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"[Math.floor(Date.now() / 1000) % 10] ?? "";
  else if ("text" in kind) text = kind.text;
  else if ("countdown_to" in kind) text = `${Math.max(0, Math.ceil((kind.countdown_to - Date.now()) / 1000))}`;
  else text = `${Math.max(0, Math.floor((Date.now() - kind.elapsed_since) / 1000))}s`;
  return <span style={css(style)}>{text}</span>;
}

export function Bar({ thread, row }: { thread: Thread; row: "top" | "bottom" }) {
  const agent = thread.agent;
  const items = thread.bars.filter(({ item: { bar, scope } }) => {
    if (bar !== row) return false;
    if (scope === "global") return true;
    return "session" in scope ? scope.session === thread.id : scope.agent === agent;
  });
  useSeconds(items.some(({ item }) => item.content.some(({ kind }) => typeof kind === "string" || !("text" in kind))));
  const side = (of: "left" | "right") =>
    items
      .filter(({ item }) => item.side === of)
      .sort((one, other) => one.item.order - other.item.order)
      .map(({ handle, clickable, item }) => {
        const content = item.content.map((span, index) => <Span key={index} span={span} />);
        return clickable ? (
          <button key={handle} type="button" className="quiet" onClick={() => thread.clickBar(handle)}>
            {content}
          </button>
        ) : (
          <span key={handle}>{content}</span>
        );
      });
  if (!items.length) return null;
  return (
    <div className={`bar ${row}`}>
      <div>{side("left")}</div>
      <div>{side("right")}</div>
    </div>
  );
}

function Toast({ thread, toast }: { thread: Thread; toast: Thread["toasts"][number] }) {
  const { id, epoch, spec } = toast;
  useEffect(() => {
    if (spec.timeout_ms === undefined) return;
    const timer = setTimeout(() => thread.toastEvent(id, epoch), spec.timeout_ms);
    return () => clearTimeout(timer);
  }, [thread, id, epoch, spec.timeout_ms]);
  return (
    <div className={`toast ${spec.level}`} role="status">
      <div>
        {spec.title && <strong>{spec.title}</strong>}
        <div className="pre">
          <Styled line={spec.body} />
        </div>
      </div>
      {spec.dismissible && (
        <button type="button" className="quiet" aria-label="Dismiss" onClick={() => thread.toastEvent(id)}>
          ✕
        </button>
      )}
    </div>
  );
}

export function Toasts({ thread }: { thread: Thread }) {
  const own = thread.toasts.filter(
    ({ spec: { scope } }) => scope === "global" || scope.session === thread.id,
  );
  return own.map((toast) => <Toast key={toast.id} thread={thread} toast={toast} />);
}
