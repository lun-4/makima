import { type ClipboardEvent, type DragEvent, type KeyboardEvent, useEffect, useRef, useState } from "react";
import type { ContentBlock } from "../generated/makima.ts";
import { textOf } from "../rpc.ts";
import { type Choice, type Thread, ranked } from "../thread.ts";
import { Completions } from "./parts.tsx";

const PICTURES = ["image/png", "image/jpeg", "image/gif", "image/webp"];
const MOST_BYTES = 20 * 1024 * 1024;
const MOST_CHOICES = 50;

type Attached = { id: number; name: string; type: string; data: string; url: string };

/** On a phone, Enter begins a new line and a button sends. */
export function isTouch(): boolean {
  return matchMedia("(pointer: coarse)").matches;
}

function base64(bytes: Uint8Array): string {
  let text = "";
  for (let at = 0; at < bytes.length; at += 0x8000) {
    text += String.fromCharCode(...bytes.subarray(at, at + 0x8000));
  }
  return btoa(text);
}

export function Composer({ thread }: { thread: Thread }) {
  const [text, setText] = useState("");
  const [pictures, setPictures] = useState<Attached[]>([]);
  const [choices, setChoices] = useState<Choice[]>([]);
  const [at, setAt] = useState(0);
  /** Where the text that a choice replaces begins. */
  const [from, setFrom] = useState(0);
  /** Which earlier message is in the field. It is a new one once it is changed. */
  const [recall, setRecall] = useState<number>();
  const input = useRef<HTMLTextAreaElement>(null);
  const files = useRef<HTMLInputElement>(null);
  const count = useRef(0);
  const asked = useRef(0);

  useEffect(() => {
    const box = input.current;
    if (!box) return;
    box.style.height = "auto";
    box.style.height = `${box.scrollHeight + box.offsetHeight - box.clientHeight}px`;
  }, [text]);

  // What a command may be called with comes from the worker, bit by bit.
  const { items } = thread.completion;
  const isRecalled = recall !== undefined && text === thread.history[recall];
  const command = /^\/(\S+)\s(.*)$/s.exec(text);
  const offered = isRecalled
    ? []
    : command
    ? items.slice(0, MOST_CHOICES).map(({ label, insertion, description, descend }) => ({
        label,
        insert: insertion,
        ...(description && { detail: description }),
        ...(descend && { descend }),
      }))
    : choices;

  const look = (value: string, caret: number) => {
    const question = ++asked.current;
    setAt(0);
    const before = value.slice(0, caret);
    const slash = /^\/(\S*)$/.exec(before);
    if (slash) {
      const names = thread.commands.map(({ name }) => name.replace(/^\//, ""));
      const byName = new Map(thread.commands.map((info) => [info.name.replace(/^\//, ""), info]));
      setFrom(0);
      setChoices(
        ranked(names, slash[1] ?? "", MOST_CHOICES).map((name) => ({
          label: `/${name}`,
          insert: `/${name} `,
          detail: byName.get(name)?.description ?? "",
        })),
      );
      return;
    }
    const run = /^\/(\S+)\s(.*)$/s.exec(before);
    const known = run && thread.commands.find(({ name }) => name.replace(/^\//, "") === run[1]);
    if (run && known) {
      setFrom(before.length - (before.split(" ").at(-1)?.length ?? 0));
      thread.completeCommand(known.name, run[2] ?? "");
      setChoices([]);
      return;
    }
    const mention = /(?:^|\s)@(\S*)$/.exec(before);
    if (mention) {
      const query = mention[1] ?? "";
      setFrom(before.length - query.length - 1);
      thread.complete(query, (found) => question === asked.current && setChoices(found));
      return;
    }
    setChoices([]);
  };

  const change = (value: string, caret: number) => {
    setText(value);
    look(value, caret);
  };

  const moveTo = (caret: number) =>
    requestAnimationFrame(() => {
      input.current?.focus();
      input.current?.setSelectionRange(caret, caret);
    });
  const take = (choice: Choice) => {
    const caret = input.current?.selectionStart ?? text.length;
    const insert = choice.descend || choice.insert.endsWith(" ") ? choice.insert : `${choice.insert} `;
    const value = text.slice(0, from) + insert + text.slice(caret);
    const end = from + insert.length;
    change(value, end);
    if (!choice.descend && !choice.insert.startsWith("/")) setChoices([]);
    moveTo(end);
  };

  useEffect(() => {
    thread.insert = (added) => {
      const caret = input.current?.selectionStart ?? text.length;
      const before = text.slice(0, caret);
      const start = /\S$/.test(before) ? `${before} ${added}` : before + added;
      change(start + text.slice(caret), start.length);
      moveTo(start.length);
    };
    return () => {
      thread.insert = undefined;
    };
  });

  /** Goes through earlier messages, from an empty field or from another one of them. */
  const recalls = (event: KeyboardEvent): boolean => {
    const step = event.key === "ArrowUp" ? -1 : event.key === "ArrowDown" ? 1 : 0;
    const isHeld = event.shiftKey || event.ctrlKey || event.altKey || event.metaKey;
    if (!step || isHeld || (text && !isRecalled)) return false;
    // Within a message of many lines, the arrows move between those first.
    const caret = input.current?.selectionStart ?? 0;
    if ((step < 0 ? text.slice(0, caret) : text.slice(caret)).includes("\n")) return false;
    const next = (isRecalled ? recall : thread.history.length) + step;
    if (next < 0 || next > thread.history.length) return false;
    const earlier = thread.history[next] ?? "";
    setRecall(next);
    setText(earlier);
    setChoices([]);
    moveTo(earlier.length);
    return true;
  };

  const attach = async (added: Iterable<File>) => {
    const config = thread.agent && thread.configs.get(thread.agent);
    if (config && !config.model.vision) {
      thread.daemon.say("This model takes no images.", true);
      return;
    }
    for (const file of added) {
      try {
        if (!PICTURES.includes(file.type)) throw new Error(`${file.name} is no PNG, JPEG, GIF or WebP image`);
        if (file.size > MOST_BYTES) throw new Error(`${file.name} is larger than 20 MB`);
        const data = base64(new Uint8Array(await file.arrayBuffer()));
        const id = ++count.current;
        const picture = { id, name: file.name, type: file.type, data, url: URL.createObjectURL(file) };
        setPictures((before) => [...before, picture]);
      } catch (error) {
        thread.daemon.say(textOf(error), true);
      }
    }
  };
  const detach = (gone: Attached) => {
    URL.revokeObjectURL(gone.url);
    setPictures((before) => before.filter((picture) => picture !== gone));
  };

  const send = () => {
    const said = text.trim();
    if ((!said && !pictures.length) || thread.lost) return;
    const blocks: ContentBlock[] = [
      ...pictures.map(({ type, data }) => ({ type: "image" as const, data, mimeType: type })),
      ...(said ? [{ type: "text" as const, text: said }] : []),
    ];
    const name = /^\/(\S+)/.exec(said)?.[1];
    const isCommand = thread.commands.some((info) => info.name.replace(/^\//, "") === name);
    thread.remember(said);
    if (isCommand) void thread.run(blocks);
    else thread.prompt(blocks);
    for (const picture of pictures) URL.revokeObjectURL(picture.url);
    setPictures([]);
    setText("");
    setChoices([]);
    asked.current += 1;
  };

  const key = (event: KeyboardEvent) => {
    if (event.nativeEvent.isComposing) return;
    if (recalls(event)) {
      event.preventDefault();
      return;
    }
    if (offered.length && !event.shiftKey) {
      const step = event.key === "ArrowDown" ? 1 : event.key === "ArrowUp" ? -1 : 0;
      if (step) {
        event.preventDefault();
        setAt((at + step + offered.length) % offered.length);
        return;
      }
      const choice = offered[Math.min(at, offered.length - 1)];
      const isWhole = choice && text === choice.insert.trimEnd();
      if (choice && (event.key === "Tab" || (event.key === "Enter" && !isWhole && !command))) {
        event.preventDefault();
        take(choice);
        return;
      }
      if (event.key === "Escape") {
        event.preventDefault();
        setChoices([]);
        return;
      }
    }
    if (event.key === "Enter" && !event.shiftKey && !isTouch()) {
      event.preventDefault();
      send();
    } else if (event.key === "Escape" && thread.works) {
      event.preventDefault();
      thread.cancel();
    }
  };
  const paste = (event: ClipboardEvent) => {
    const added = [...event.clipboardData.files];
    if (!added.length) return;
    event.preventDefault();
    void attach(added);
  };
  const drop = (event: DragEvent) => {
    event.preventDefault();
    void attach(event.dataTransfer.files);
  };

  return (
    <div className="composer" onDrop={drop} onDragOver={(event) => event.preventDefault()}>
      <Completions choices={offered} at={at} take={take} />
      {pictures.length > 0 && (
        <div className="pictures">
          {pictures.map((picture) => (
            <button
              key={picture.id}
              type="button"
              aria-label={`Remove ${picture.name}`}
              onClick={() => detach(picture)}
            >
              <img src={picture.url} alt={picture.name} />
            </button>
          ))}
        </div>
      )}
      <div className="line">
        <button type="button" aria-label="Attach an image" onClick={() => files.current?.click()}>
          +
        </button>
        <input
          ref={files}
          type="file"
          hidden
          multiple
          accept={PICTURES.join(",")}
          onChange={(event) => {
            void attach([...(event.target.files ?? [])]);
            event.target.value = "";
          }}
        />
        <textarea
          ref={input}
          rows={1}
          value={text}
          placeholder={thread.works ? "Say something meanwhile" : "Message, / for commands, @ for files"}
          aria-label="Message"
          onChange={(event) => change(event.target.value, event.target.selectionStart)}
          onKeyDown={key}
          onPaste={paste}
        />
        {thread.works && (
          <button type="button" className="bad" aria-label="Stop the turn" onClick={() => thread.cancel()}>
            Stop
          </button>
        )}
        <button
          type="button"
          className="good"
          disabled={(!text.trim() && !pictures.length) || thread.lost !== undefined}
          onClick={send}
        >
          Send
        </button>
      </div>
    </div>
  );
}
