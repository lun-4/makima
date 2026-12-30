import { type KeyboardEvent, type ReactNode, useEffect, useRef, useState } from "react";
import { DARK_MODULE } from "../generated/ukai.ts";
import type { Choice } from "../generated/core.ts";

const DAY = 86_400;

export function secondsSince(at: number): number {
  return Math.max(0, Math.floor((Date.now() - at) / 1000));
}

export function age(at: number): string {
  const passed = secondsSince(at);
  if (passed < 60) return "now";
  if (passed < 3600) return `${Math.floor(passed / 60)}m`;
  if (passed < DAY) return `${Math.floor(passed / 3600)}h`;
  return `${Math.floor(passed / DAY)}d`;
}

export function size(bytes: number): string {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return unit ? `${value.toFixed(1)} ${units[unit]}` : `${bytes} B`;
}

/** How long ago that was. A screen reader is not told each second. */
export function Passed({ since }: { since: number }) {
  useSeconds(true);
  return <span aria-hidden="true"> for {secondsSince(since)} s</span>;
}

/** Not one that only ends a word in an input method. */
export function isKey(event: KeyboardEvent, key: string): boolean {
  return event.key === key && !event.nativeEvent.isComposing;
}

/** Something above everything else. Escape and a tap beside it close it. One that came up by itself
 * leaves the focus where it is until it `listens`. */
export function Dialog(props: {
  title: string;
  close: () => void;
  children: ReactNode;
  wide?: boolean;
  listens?: boolean;
}) {
  const { listens = true } = props;
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!listens) return;
    const before = document.activeElement;
    // The button that closes it comes first in the page, and Enter is not to press that.
    const all = box.current?.querySelectorAll<HTMLElement>("[data-first], input, textarea, button");
    const inside = [...(all ?? [])].filter((element) => !element.closest("header"));
    const first = inside.find((element) => element.matches("[data-first]")) ?? inside[0];
    (first ?? box.current)?.focus();
    return () => (before instanceof HTMLElement ? before.focus() : undefined);
  }, [listens]);
  const key = (event: KeyboardEvent) => {
    if (isKey(event, "Escape")) {
      event.stopPropagation();
      props.close();
    }
  };
  return (
    <div
      className="shade"
      onPointerDown={(event) => event.target === event.currentTarget && props.close()}
      onKeyDown={key}
    >
      <div
        ref={box}
        className={props.wide ? "dialog wide" : "dialog"}
        role="dialog"
        aria-modal="true"
        aria-label={props.title}
        tabIndex={-1}
      >
        <header>
          <h2>{props.title}</h2>
          <button type="button" className="quiet" aria-label="Close" onClick={props.close}>
            ✕
          </button>
        </header>
        {props.children}
      </div>
    </div>
  );
}

/** What a camera needs of light around a code, in modules. */
const QUIET_ZONE = 4;

/** Dark on light in every theme, as not every camera reads the reverse. */
export function QrCode({ rows, label }: { rows: string[]; label: string }) {
  const side = rows.length + 2 * QUIET_ZONE;
  const dark = rows.flatMap((row, y) =>
    [...row].flatMap((module, x) => (module === DARK_MODULE ? [`M${x} ${y}h1v1h-1z`] : [])),
  );
  return (
    <svg
      className="qr"
      role="img"
      aria-label={label}
      viewBox={`${-QUIET_ZONE} ${-QUIET_ZONE} ${side} ${side}`}
      shapeRendering="crispEdges"
    >
      <rect x={-QUIET_ZONE} y={-QUIET_ZONE} width={side} height={side} fill="#fff" />
      <path d={dark.join("")} fill="#000" />
    </svg>
  );
}

export type Question = {
  title: string;
  text: string[];
  yes: string;
  /** Asks for a line of text. */
  input?: string;
  /** That line may stay empty. */
  optional?: boolean;
  bad?: boolean;
  /** Gets the line. */
  then(text: string): void;
};

/** Below what a dialog asks. */
export function Decide(props: { close: () => void; yes: string; go: () => void; bad?: boolean; disabled?: boolean }) {
  return (
    <footer>
      <button type="button" onClick={props.close}>
        Cancel
      </button>
      <button type="button" className={props.bad ? "bad" : "good"} disabled={props.disabled} onClick={props.go}>
        {props.yes}
      </button>
    </footer>
  );
}

export function Confirm({ ask, close }: { ask: Question; close: () => void }) {
  const [text, setText] = useState(ask.input ?? "");
  const go = () => {
    if (ask.input !== undefined && !ask.optional && !text.trim()) return;
    close();
    ask.then(text.trim());
  };
  return (
    <Dialog title={ask.title} close={close}>
      {ask.text.map((line, index) => (
        <p key={index}>{line}</p>
      ))}
      {ask.input !== undefined && (
        <input
          value={text}
          aria-label={ask.title}
          onChange={(event) => setText(event.target.value)}
          onKeyDown={(event) => isKey(event, "Enter") && go()}
        />
      )}
      <Decide close={close} yes={ask.yes} go={go} bad={ask.bad ?? false} />
    </Dialog>
  );
}

export type Option = { key: string; label: string; detail?: string; section?: string; chosen?: boolean };

/** Which of the choices the keys are at. A new list begins at its first one, and Escape hides it. */
export function useChoices(choices: Choice[], take: (choice: number) => void) {
  const [at, setAt] = useState(0);
  const [hidden, setHidden] = useState<Choice[]>();
  useEffect(() => setAt(0), [choices]);
  const shown = choices === hidden ? [] : choices;
  /** Whether the key was for the list. */
  const press = (key: string): boolean => {
    const step = key === "ArrowDown" ? 1 : key === "ArrowUp" ? -1 : 0;
    if (!shown.length) return false;
    if (step) setAt((at + step + shown.length) % shown.length);
    else if (key === "Escape") setHidden(choices);
    else if (key === "Enter" || key === "Tab") take(at);
    else return false;
    return true;
  };
  return { shown, at, press };
}

/** What fits what is being typed. The field itself handles the keys. */
export function Completions({ choices, at, take }: { choices: Choice[]; at: number; take: (choice: number) => void }) {
  if (!choices.length) return null;
  return (
    <div className="completions" role="listbox" aria-label="Completions">
      {choices.map(({ label, detail }, index) => (
        <button
          key={index}
          type="button"
          role="option"
          aria-selected={index === at}
          className={index === at ? "option at" : "option"}
          // The text keeps the focus, and a phone its keyboard.
          onPointerDown={(event) => event.preventDefault()}
          onClick={() => take(index)}
          ref={(shown) => (index === at ? shown?.scrollIntoView({ block: "nearest" }) : undefined)}
        >
          <span>{label}</span>
          {detail && <span className="dim">{detail}</span>}
        </button>
      ))}
    </div>
  );
}

/** A list to choose from, with a filter. */
export function Pick(props: {
  title: string;
  options: Option[];
  pick: (key: string) => void;
  close: () => void;
  note?: string;
  action?: { label: string; run: () => void };
  first?: number;
  moved?: (key: string) => void;
}) {
  const [wanted, setWanted] = useState("");
  const [at, setAt] = useState(props.first ?? 0);
  const list = useRef<HTMLDivElement>(null);
  const words = wanted.toLowerCase().split(/\s+/).filter(Boolean);
  const shown = props.options.filter((option) => {
    const text = `${option.label} ${option.detail ?? ""} ${option.section ?? ""}`.toLowerCase();
    return words.every((word) => text.includes(word));
  });
  const move = (to: number) => {
    const next = Math.max(0, Math.min(shown.length - 1, to));
    setAt(next);
    const option = shown[next];
    if (option) props.moved?.(option.key);
    list.current?.children[next]?.scrollIntoView({ block: "nearest" });
  };
  const key = (event: KeyboardEvent) => {
    if (event.nativeEvent.isComposing) return;
    const steps: Record<string, number> = { ArrowDown: 1, ArrowUp: -1, PageDown: 10, PageUp: -10 };
    const step = steps[event.key];
    if (step !== undefined) {
      event.preventDefault();
      move(at + step);
    } else if (event.key === "Enter" && event.target instanceof HTMLInputElement) {
      event.preventDefault();
      const option = shown[at];
      if (option) props.pick(option.key);
    }
  };
  let section: string | undefined;
  return (
    <Dialog title={props.title} close={props.close}>
      <div className="pick" onKeyDown={key}>
        <div className="line">
          <input
            placeholder="Filter"
            aria-label="Filter"
            value={wanted}
            onChange={(event) => {
              setWanted(event.target.value);
              setAt(0);
            }}
          />
          {props.action && (
            <button
              type="button"
              onClick={props.action.run}
            >
              {props.action.label}
            </button>
          )}
        </div>
        {props.note && <p className="dim">{props.note}</p>}
        <div className="options" role="listbox" ref={list}>
          {shown.map((option, index) => {
            const heads = option.section !== undefined && option.section !== section;
            section = option.section;
            return (
              <div key={option.key}>
                {heads && <div className="section">{option.section}</div>}
                <button
                  type="button"
                  role="option"
                  aria-selected={index === at}
                  className={index === at ? "option at" : "option"}
                  onClick={() => props.pick(option.key)}
                >
                  <span>
                    {option.chosen ? "✓ " : ""}
                    {option.label}
                  </span>
                  {option.detail && <span className="dim">{option.detail}</span>}
                </button>
              </div>
            );
          })}
          {!shown.length && <p className="dim">Nothing fits.</p>}
        </div>
      </div>
    </Dialog>
  );
}

/** Draws again every second, for something that counts. */
export function useSeconds(runs: boolean): void {
  const [, tick] = useState(0);
  useEffect(() => {
    if (!runs) return;
    const timer = setInterval(() => tick((count) => count + 1), 1000);
    return () => clearInterval(timer);
  }, [runs]);
}