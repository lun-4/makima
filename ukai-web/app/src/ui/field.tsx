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
  useLayoutEffect(() => {
    const it = box.current;
    if (!it) return;
    it.value = field.text;
    if (grows) fit(it);
    // Not when it is opened, nor when a message left it: a phone would show its keyboard.
    if (before.current && field.text) it.focus();
    before.current = field.revision;
    if (document.activeElement !== it) return;
    const caret = [...field.text].slice(0, field.caret).join("").length;
    it.setSelectionRange(caret, caret);
  }, [field.revision]);
  return (
    <textarea
      {...rest}
      ref={box}
      onChange={({ currentTarget: it }) => {
        if (grows) fit(it);
        const caret = [...it.value.slice(0, it.selectionStart)].length;
        write({ revision: field.revision, text: it.value, caret });
      }}
    />
  );
}

/** On a phone, Enter begins a new line and a button sends. */
export function isTouch(): boolean {
  return matchMedia("(pointer: coarse)").matches;
}
