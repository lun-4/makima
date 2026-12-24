import { type KeyboardEvent, type ReactNode, useEffect, useRef, useState } from "react";
import { DARK_MODULE } from "../generated/ukai.ts";
import { textOf } from "../rpc.ts";

const DAY = 86_400;

export function age(seconds: number): string {
  const passed = Math.max(0, Math.floor(Date.now() / 1000) - seconds);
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

/** Something above everything else. Escape and a tap beside it close it. */
export function Dialog(props: {
  title: string;
  close: () => void;
  children: ReactNode;
  wide?: boolean;
}) {
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const before = document.activeElement;
    // The button that closes it comes first in the page, and Enter is not to press that.
    const all = box.current?.querySelectorAll<HTMLElement>("[data-first], input, textarea, button");
    const inside = [...(all ?? [])].filter((element) => !element.closest("header"));
    const first = inside.find((element) => element.matches("[data-first]")) ?? inside[0];
    (first ?? box.current)?.focus();
    return () => (before instanceof HTMLElement ? before.focus() : undefined);
  }, []);
  const key = (event: KeyboardEvent) => {
    if (event.key === "Escape") {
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

export type Check = { key: string; label: string; on: boolean };

export type Question = {
  title: string;
  text: string[];
  yes: string;
  /** Asks for a line of text. */
  input?: string;
  /** That line may stay empty. */
  optional?: boolean;
  checks?: Check[];
  /** What there is to check once these keys are on, when that depends on them. */
  recheck?(checked: string[]): Promise<Check[]>;
  bad?: boolean;
  /** Gets the line, and the keys of the checks that are on. */
  then(text: string, checked: string[]): void;
};

export function Confirm({ ask, close }: { ask: Question; close: () => void }) {
  const [checks, setChecks] = useState(ask.checks ?? []);
  /** Whether what the checks mean is still asked for, or why nobody knows. */
  const [unsure, setUnsure] = useState<boolean | string>(false);
  const turn = useRef(0);
  const [text, setText] = useState(ask.input ?? "");
  const [checked, setChecked] = useState(checks.flatMap(({ key, on }) => (on ? [key] : [])));
  const check = async (key: string, on: boolean) => {
    const next = on ? [...checked, key] : checked.filter((other) => other !== key);
    setChecked(next);
    if (!ask.recheck) return;
    const mine = ++turn.current;
    setUnsure(true);
    try {
      const now = await ask.recheck(next);
      if (mine !== turn.current) return;
      setChecks(now);
      setChecked(now.flatMap(({ key, on }) => (on ? [key] : [])));
      setUnsure(false);
    } catch (error) {
      if (mine === turn.current) setUnsure(textOf(error));
    }
  };
  const go = () => {
    if (unsure) return;
    if (ask.input !== undefined && !ask.optional && !text.trim()) return;
    close();
    ask.then(text.trim(), checked);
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
          onKeyDown={(event) => event.key === "Enter" && go()}
        />
      )}
      {checks.length > 0 && (
        <div className="checks">
          {checks.map(({ key, label }) => (
            <label key={key} className="check">
              <input
                type="checkbox"
                checked={checked.includes(key)}
                onChange={(event) => void check(key, event.target.checked)}
              />
              {label}
            </label>
          ))}
        </div>
      )}
      {typeof unsure === "string" && <p>{unsure}</p>}
      <footer>
        <button type="button" onClick={close}>
          Cancel
        </button>
        <button type="button" className={ask.bad ? "bad" : "good"} disabled={unsure !== false} onClick={go}>
          {ask.yes}
        </button>
      </footer>
    </Dialog>
  );
}

export type Option = { key: string; label: string; detail?: string; section?: string; chosen?: boolean };

/** What fits what is being typed. The field itself handles the keys. */
export function Completions<C extends { label: string; detail?: string }>(props: {
  choices: C[];
  at: number;
  take: (choice: C) => void;
}) {
  const { choices, at, take } = props;
  if (!choices.length) return null;
  return (
    <div className="completions" role="listbox" aria-label="Completions">
      {choices.map((choice, index) => (
        <button
          key={choice.label}
          type="button"
          role="option"
          aria-selected={index === at}
          className={index === at ? "option at" : "option"}
          // The text keeps the focus, and a phone its keyboard.
          onPointerDown={(event) => event.preventDefault()}
          onClick={() => take(choice)}
          ref={(shown) => (index === at ? shown?.scrollIntoView({ block: "nearest" }) : undefined)}
        >
          <span>{choice.label}</span>
          {choice.detail && <span className="dim">{choice.detail}</span>}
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
    const steps: Record<string, number> = { ArrowDown: 1, ArrowUp: -1, PageDown: 10, PageUp: -10 };
    const step = steps[event.key];
    if (step !== undefined) {
      event.preventDefault();
      move(at + step);
    } else if (event.key === "Enter") {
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
              // Enter would choose from the list otherwise.
              onKeyDown={(event) => event.key === "Enter" && event.stopPropagation()}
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
