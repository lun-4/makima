// Windows, bars and toasts of plugins, which run in the thread's worker. They are lines of styled
// text, and what the user does with them goes back as events.

import { type KeyboardEvent, type MouseEvent, type ReactNode, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { BarSpan, KeyCode, KeyEvent, Size, ToastEntry, WindowEvent } from "../generated/makima.ts";
import { ONLY, type WindowState, surface, surfaces, touch } from "../surfaces.ts";
import { secondsSince, useSeconds } from "./parts.tsx";
import { Styled, css } from "./text.tsx";
import type { Here } from "./thread.tsx";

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

function PluginWindow(props: { here: Here; win: number; window: WindowState; top: boolean }) {
  const { win, top } = props;
  const { tell } = props.here;
  const { config, buffer, size, cursor, cursor_before, moves } = props.window;
  const room = useRef<HTMLDivElement>(null);
  const grid = useRef<HTMLDivElement>(null);
  const cell = useRef<HTMLSpanElement>(null);
  const typed = useRef<HTMLInputElement>(null);
  // Where the plugin moved the view last, which the user did not.
  const placed = useRef(0);
  const pressedBeside = useRef(false);
  const [own, setOwn] = useState<Size | null>(null);
  const { width, height } = config;
  const cells = size ?? own;

  const report = (event: WindowEvent) => tell(touch("window", win, event));

  // How many cells fit, as a terminal would tell. The worker listens to the client whose window it is.
  useLayoutEffect(() => {
    const measure = () => {
      const [around, one] = [room.current?.getBoundingClientRect(), cell.current?.getBoundingClientRect()];
      if (!around || !one || !one.width) return;
      const most = { width: Math.floor(around.width / (one.width / 10)) - 2, height: Math.floor((around.height * 0.8) / one.height) - 2 };
      const wanted = (of: typeof width, all: number) => ("abs" in of ? of.abs : Math.floor((all * of.percent) / 100));
      const fits = {
        width: Math.max(1, Math.min(most.width, wanted(width, most.width))),
        height: Math.max(1, Math.min(most.height, wanted(height, most.height))),
      };
      setOwn(fits);
      report({ type: "resize", ...fits });
    };
    measure();
    addEventListener("resize", measure);
    return () => removeEventListener("resize", measure);
  }, [tell, win, JSON.stringify([width, height])]);

  useEffect(() => {
    if (top) grid.current?.focus();
  }, [top]);
  useLayoutEffect(() => {
    const view = grid.current;
    if (!view) return;
    const before = view.scrollTop;
    for (const row of [cursor_before, cursor]) {
      if (row !== null) view.children[row]?.scrollIntoView({ block: "nearest" });
    }
    if (view.scrollTop !== before) placed.current = view.scrollTop;
  }, [moves, cells?.height]);
  const scrolled = () => {
    const view = grid.current;
    const row = view?.children[0]?.getBoundingClientRect().height;
    if (!view || !row || Math.abs(view.scrollTop - placed.current) < 1) return;
    placed.current = view.scrollTop;
    report({ type: "scroll", top: 1 + Math.round(view.scrollTop / row) });
  };

  const send = (key: KeyEvent | undefined) => key && report({ type: "key", key });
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
    report({ type: "click", row: Number(at.getAttribute("data-row")), col });
  };
  return (
    <div
      className="shade window-room"
      ref={room}
      onPointerDown={(event) => {
        pressedBeside.current = event.target === event.currentTarget;
      }}
      onClick={(event) => {
        const isBeside = pressedBeside.current && event.target === event.currentTarget;
        if (isBeside && top && config.close_on_click_outside) report({ type: "close" });
      }}
    >
      <section
        className="window"
        role="dialog"
        aria-label={config.title.trim() || "Plugin window"}
        onKeyDown={press}
        onPaste={(event) => {
          event.preventDefault();
          report({ type: "paste", text: event.clipboardData.getData("text/plain") });
        }}
      >
        <header>
          <h2>{config.title.trim()}</h2>
          <button
            type="button"
            className="quiet"
            aria-label="Close"
            onClick={() => report({ type: "close" })}
          >
            ✕
          </button>
        </header>
        <div
          ref={grid}
          className="grid"
          tabIndex={0}
          onClick={click}
          onScroll={scrolled}
          style={{
            ...(size && { width: `calc(${size.width}ch + 2px)` }),
            ...(cells && { maxHeight: `${cells.height}lh` }),
          }}
        >
          {buffer?.lines.map((line, index) => (
            <div
              key={index}
              data-row={index + 1}
              className={config.cursor_line && cursor === index ? "row at" : "row"}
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

/** A panel stands above the field, unless it takes the keys: then it lies above the thread like the rest. */
function isDocked({ config, focus }: WindowState): boolean {
  return config.split === "panel" && !focus;
}

export function floats(window: WindowState): boolean {
  return window.config.visible && !isDocked(window);
}

export function Windows({ here }: { here: Here }) {
  const shown = surfaces(here.thread, "window").filter(([, window]) => floats(window));
  const sorted = shown.toSorted(([, one], [, other]) => one.config.zindex - other.config.zindex);
  return sorted.map(([win, window], index) => (
    <PluginWindow key={win} here={here} win={win} window={window} top={index === sorted.length - 1} />
  ));
}

/** Above the field, where they take neither the keys nor the conversation. */
export function Panels({ here }: { here: Here }) {
  const shown = surfaces(here.thread, "window").filter(([, window]) => window.config.visible && isDocked(window));
  if (!shown.length) return null;
  const sorted = shown.toSorted(([, one], [, other]) => one.config.order - other.config.order);
  const panels = sorted.map(([win, { config, buffer }]) => (
    <section key={win} className="panel" aria-label={config.title.trim() || "Plugin panel"}>
      {config.title.trim() && <h2>{config.title.trim()}</h2>}
      <div className="grid" style={{ maxHeight: "abs" in config.height ? `${config.height.abs}lh` : `${config.height.percent}dvh` }}>
        {buffer?.lines.map((line, index) => (
          <div key={index} className="row">
            <Styled line={line} />
            {"\u200b"}
          </div>
        ))}
      </div>
      {config.footer.length > 0 && (
        <p className="dim">
          {config.footer.map(([key, label]) => (
            <span key={key + label}>
              <kbd>{key}</kbd> {label}{" "}
            </span>
          ))}
        </p>
      )}
    </section>
  ));
  return <div className="panels">{panels}</div>;
}

function Span({ span: { kind, style, bold, dim } }: { span: BarSpan }) {
  let text = "";
  if (kind === "spinner") text = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"[Math.floor(Date.now() / 1000) % 10] ?? "";
  else if ("text" in kind) text = kind.text;
  else if ("countdown_to" in kind) text = `${Math.max(0, Math.ceil((kind.countdown_to - Date.now()) / 1000))}`;
  else text = `${secondsSince(kind.elapsed_since)}s`;
  const weight = { ...(bold && { fontWeight: "bold" }), ...(dim && { opacity: 0.7 }) };
  return <span style={{ ...css(style), ...weight }}>{text}</span>;
}

export function Bar({ here, row }: { here: Here; row: "top" | "bottom" }) {
  const items = surface(here.thread, "bars")?.items.filter(({ item }) => item.bar === row) ?? [];
  useSeconds(items.some(({ item }) => item.content.some(({ kind }) => typeof kind === "string" || !("text" in kind))));
  const side = (of: "left" | "right") =>
    items
      .filter(({ item }) => item.side === of)
      .sort((one, other) => one.item.order - other.item.order)
      .map(({ handle, clickable, item }) => {
        const button = (key: number, content: ReactNode, span?: string) => (
          <button
            key={key}
            type="button"
            className="quiet"
            onClick={() => here.tell(touch("bars", ONLY, { type: "click", handle, ...(span !== undefined && { span }) }))}
          >
            {content}
          </button>
        );
        const hasParts = clickable && item.content.some(({ id }) => id !== undefined);
        const content = item.content.map((span, index) => {
          const shown = <Span key={index} span={span} />;
          return hasParts && span.id !== undefined ? button(index, shown, span.id) : shown;
        });
        return clickable && !hasParts ? button(handle, content) : <span key={handle}>{content}</span>;
      });
  if (!items.length) return null;
  return (
    <div className={`bar ${row}`}>
      <div>{side("left")}</div>
      <div>{side("right")}</div>
    </div>
  );
}

function Toast({ here, toast: { id, spec } }: { here: Here; toast: ToastEntry }) {
  return (
    <div className={`toast ${spec.level}`} role="status">
      <div>
        {spec.title && <strong>{spec.title}</strong>}
        <div className="pre">
          <Styled line={spec.body} />
        </div>
      </div>
      {spec.dismissible && (
        <button
          type="button"
          className="quiet"
          aria-label="Dismiss"
          onClick={() => here.tell(touch("toasts", ONLY, { type: "dismissed", id }))}
        >
          ✕
        </button>
      )}
    </div>
  );
}

export function Toasts({ here }: { here: Here }) {
  return surface(here.thread, "toasts")?.map((toast) => <Toast key={toast.id} here={here} toast={toast} />);
}
