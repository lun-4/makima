import { type ComponentProps, useLayoutEffect, useRef } from "react";
import type { Field, Written } from "../generated/core.ts";

type Props = Omit<ComponentProps<"textarea">, "value" | "defaultValue" | "onChange" | "ref"> & {
  field: Field;
  write: (written: Written) => void;
  /** It is as high as its text. */
  grows?: boolean;
};

function fit(box: HTMLTextAreaElement): void {
  box.style.height = "auto";
  box.style.height = `${box.scrollHeight + box.offsetHeight - box.clientHeight}px`;
}

/** Where the user writes, and the core as well. The box is ahead of the core, so its text is replaced
 * only when the core wrote. */
export function TextField({ field, write, grows = false, ...rest }: Props) {
  const box = useRef<HTMLTextAreaElement>(null);
  const before = useRef(0);
  // A box knows no other line end than \n, and a file is to keep its own.
  const end = useRef("\n");
  useLayoutEffect(() => {
    const it = box.current;
    if (!it) return;
    end.current = field.text.includes("\r\n") ? "\r\n" : "\n";
    it.value = field.text;
    if (grows) fit(it);
    // Not when it is opened, nor when a message left it: a phone would show its keyboard.
    if (before.current && field.text) it.focus();
    before.current = field.revision;
    if (document.activeElement !== it) return;
    const caret = [...field.text].slice(0, field.caret).join("").replaceAll("\r\n", "\n").length;
    it.setSelectionRange(caret, caret);
  }, [field.revision]);
  return (
    <textarea
      dir="auto"
      {...rest}
      ref={box}
      onChange={({ currentTarget: it }) => {
        if (grows) fit(it);
        const text = it.value.replaceAll("\n", end.current);
        const caret = [...it.value.slice(0, it.selectionStart).replaceAll("\n", end.current)].length;
        write({ revision: field.revision, text, caret });
      }}
    />
  );
}

const LETTERS = ["font", "letterSpacing", "wordSpacing", "lineHeight", "tabSize"] as const;
/** As wide as nothing, and still in a row. */
const NOTHING = "\u200b";

/** Whether the caret is in the first row on screen, or in the last one. A long line has many, and a
 * box does not tell where they break, so the text is laid out again beside it. */
export function isInEndRow(box: HTMLTextAreaElement, isFirst: boolean): boolean {
  const { value, selectionStart, selectionEnd } = box;
  const caret = isFirst ? selectionStart : selectionEnd;
  const style = getComputedStyle(box);
  const copy = document.createElement("div");
  for (const name of LETTERS) copy.style[name] = style[name];
  const beside = box.offsetWidth - box.clientWidth;
  const width = parseFloat(style.width) - beside - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight);
  Object.assign(copy.style, {
    position: "absolute",
    top: "0",
    left: "0",
    visibility: "hidden",
    boxSizing: "content-box",
    width: `${width}px`,
    whiteSpace: "pre-wrap",
    overflowWrap: "break-word",
  });
  const mark = (text: string) => {
    const span = document.createElement("span");
    span.textContent = text;
    return span;
  };
  // At a break, the caret is in the row of the letter behind it.
  const next = /^[^\n]/u.exec(value.slice(caret))?.[0] ?? "";
  const at = mark(next || NOTHING);
  const end = mark(isFirst ? "" : NOTHING);
  const rest = value.slice(caret + next.length);
  copy.append(...(isFirst ? [end] : []), value.slice(0, caret), at, rest, ...(isFirst ? [] : [end]));
  document.body.append(copy);
  const isThere = at.offsetTop === end.offsetTop;
  copy.remove();
  return isThere;
}

/** On a phone, Enter begins a new line and a button sends. */
export function isTouch(): boolean {
  return matchMedia("(pointer: coarse)").matches;
}
