import { type ClipboardEvent, type DragEvent, type KeyboardEvent, useEffect, useRef } from "react";
import type { Attached, ComposeAction } from "../generated/core.ts";
import { PICTURES } from "../pictures.ts";
import type { Here } from "./thread.tsx";
import { isEscapeOfItsOwn } from "./escape.ts";
import { TextField, isInEndRow, isTouch } from "./field.tsx";
import { Completions, useChoices } from "./parts.tsx";
import { usePicture, useShell } from "./use.ts";

function Preview({ thread, picture, remove }: { thread: string; picture: Attached; remove: () => void }) {
  const { id, name } = picture;
  const { pictures } = useShell();
  const url = usePicture(() => pictures.blob(thread, id), [pictures, thread, id]);
  return (
    <button type="button" aria-label={`Remove ${name}`} onClick={remove}>
      {url ? <img src={url} alt={name} /> : name}
    </button>
  );
}

/** `choose` says whether the browser's file chooser is open over the thread. */
export function Composer({ here, choose }: { here: Here; choose: (isChoosing: boolean) => void }) {
  const { id, thread, tell } = here;
  const { pictures: files } = useShell();
  const { field, choices, pictures, is_held } = thread.draft;
  const picker = useRef<HTMLInputElement>(null);
  const compose = (act: ComposeAction) => tell({ compose: act });
  const take = (choice: number) => compose({ take: { choice } });
  const { shown, at, press } = useChoices(choices, take);
  const reading = pictures.filter((picture) => !picture.is_read).length;
  const { is_working } = thread.status;

  useEffect(() => files.follow(id, pictures), [files, id, pictures]);
  useEffect(() => {
    const input = picker.current;
    if (!input) return;
    const done = () => choose(false);
    const ends = ["change", "cancel"] as const;
    for (const end of ends) input.addEventListener(end, done);
    // Where no cancel comes, the window gets the focus back.
    addEventListener("focus", done);
    return () => {
      for (const end of ends) input.removeEventListener(end, done);
      removeEventListener("focus", done);
      done();
    };
  }, [choose]);

  const key = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    const box = event.currentTarget;
    const { value } = box;
    const isPlain = !(event.shiftKey || event.ctrlKey || event.altKey || event.metaKey);
    /** Whether something was done with it. */
    const isUsed = (): boolean => {
      if (is_held) {
        if (event.key === "Escape") compose("unhold");
        return true;
      }
      // A command that is whole goes out, whatever its arguments could be.
      const isWhole = /^\/\S+\s/.test(value) || shown[at]?.label === value.trim();
      if (!event.shiftKey && !(event.key === "Enter" && isWhole) && press(event.key)) return true;
      if (event.key === "Enter" && !event.shiftKey && !isTouch()) {
        compose("send");
        return true;
      }
      if (event.key === "Escape" && is_working) {
        if (isEscapeOfItsOwn()) tell("escape");
        return true;
      }
      // Within a message of many rows, the arrows move between those first.
      const is_older = event.key === "ArrowUp";
      if (!isPlain || !(is_older || event.key === "ArrowDown")) return false;
      if (!isInEndRow(box, is_older)) return false;
      compose({ recall: { is_older } });
      return true;
    };
    if (!event.nativeEvent.isComposing && isUsed()) event.preventDefault();
  };
  const paste = (event: ClipboardEvent) => {
    const added = [...event.clipboardData.files];
    if (!added.length) return;
    event.preventDefault();
    files.attach(id, added);
  };
  const drop = (event: DragEvent) => {
    event.preventDefault();
    files.attach(id, event.dataTransfer.files);
  };

  return (
    <div className="composer" onDrop={drop} onDragOver={(event) => event.preventDefault()}>
      <Completions choices={shown} at={at} take={take} />
      {pictures.length > 0 && (
        <div className="pictures">
          {pictures.map((picture) => (
            <Preview
              key={picture.id}
              thread={id}
              picture={picture}
              remove={() => compose({ detach: { id: picture.id } })}
            />
          ))}
        </div>
      )}
      {(reading > 0 || is_held) && (
        <p className="reading" role="status">
          Reading {reading === 1 ? "an image" : `${reading} images`}…{is_held && " The message goes out after that."}
          {is_held && (
            <button type="button" className="quiet" onClick={() => compose("unhold")}>
              Go on writing
            </button>
          )}
        </p>
      )}
      <div className="line">
        <button
          type="button"
          aria-label="Attach an image"
          onClick={() => {
            choose(true);
            picker.current?.click();
          }}
        >
          +
        </button>
        <input
          ref={picker}
          type="file"
          hidden
          multiple
          accept={PICTURES.join(",")}
          onChange={(event) => {
            files.attach(id, [...(event.target.files ?? [])]);
            event.target.value = "";
          }}
        />
        <TextField
          field={field}
          write={(write) => compose({ write })}
          grows
          rows={1}
          readOnly={is_held}
          // The core writes the draft into it first, and what was typed before that would be gone.
          disabled={!field.revision}
          placeholder={is_working ? "Say something meanwhile" : "Message, / for commands, @ for files"}
          aria-label="Message"
          onKeyDown={key}
          onPaste={paste}
        />
        {is_working && (
          <button type="button" className="bad" aria-label="Stop the turn" onClick={() => tell("stop")}>
            Stop
          </button>
        )}
        <button
          type="button"
          className="good"
          disabled={is_held || thread.link !== "ready"}
          onClick={() => compose("send")}
        >
          Send
        </button>
      </div>
    </div>
  );
}
