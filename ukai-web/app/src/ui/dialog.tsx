// What the core itself has open: a prompt to go back to, a plan, a login, the MCP
// servers. One view draws them all, step by step.

import { useState } from "react";
import type { Dialog as Shown, DialogAction, DialogOption } from "../generated/core.ts";
import { Decide, Dialog } from "./parts.tsx";
import { Markdown } from "./text.tsx";
import type { Here } from "./thread.tsx";

function Option({ option, choose }: { option: DialogOption; choose: () => void }) {
  const { label, detail, is_on } = option;
  return (
    <button
      type="button"
      className={is_on ? "option at" : "option"}
      {...(is_on !== null && { role: "switch", "aria-checked": is_on })}
      onClick={choose}
    >
      <span>
        {is_on !== null && (is_on ? "☑ " : "☐ ")}
        {label}
      </span>
      {detail && <span className="dim">{detail}</span>}
    </button>
  );
}

function Field({ field, write, close }: { field: NonNullable<Shown["field"]>; write: (text: string) => void; close: () => void }) {
  const [text, setText] = useState(field.text);
  return (
    <form
      onSubmit={(event) => {
        event.preventDefault();
        write(text);
      }}
    >
      <label>
        {field.prompt}
        <input
          data-first
          type={field.is_secret ? "password" : "text"}
          autoComplete="off"
          value={text}
          onChange={(event) => setText(event.target.value)}
        />
      </label>
      <Decide close={close} yes="Go on" go={() => write(text)} />
    </form>
  );
}

/** Only pages of the web are opened, whatever a provider sends. */
function isPage(url: string): boolean {
  return /^https?:\/\//.test(url);
}

export function CoreDialog({ here, dialog }: { here: Here; dialog: Shown }) {
  const { id, kind, title, text, url, field, options, is_waiting } = dialog;
  const listens = kind !== "plan" || here.thread.answers === "taken";
  const act = (act: DialogAction) => here.tell({ dialog: { id, act } });
  const close = () => act("close");
  return (
    <Dialog title={title} close={close} listens={listens} wide>
      {text && <Markdown text={text} />}
      {url && isPage(url) && (
        <p>
          <a href={url} target="_blank" rel="noreferrer">
            Open {url}
          </a>
        </p>
      )}
      {options.length > 0 && (
        <fieldset className="options" disabled={!listens}>
          {options.map((option, index) => (
            <div key={index}>
              {option.section && option.section !== options[index - 1]?.section && <h3>{option.section}</h3>}
              <Option option={option} choose={() => !is_waiting && act({ choose: { option: index } })} />
            </div>
          ))}
        </fieldset>
      )}
      {field && <Field field={field} write={(text) => act({ write: { text } })} close={close} />}
      {is_waiting && (
        <p className="works" role="status">
          Waiting
        </p>
      )}
    </Dialog>
  );
}
