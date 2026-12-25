import { useEffect, useState } from "react";
import type { MachineChoice, NewThread, NewThreadAction, Placement, SourceAnswer, StartQuestion } from "../generated/core.ts";
import { TextField, isTouch } from "./field.tsx";
import { Completions, Decide, Dialog, Pick, size, useChoices } from "./parts.tsx";
import { useNames, useShell, useView } from "./use.ts";

const PLACES: Record<Extract<Placement, string>, string> = {
  primary: "primary",
  has_copy: "has copy",
  scratch: "",
  offline: "offline",
};
const DEFAULT_MODEL = "The machine's default";

type Act = (act: NewThreadAction) => void;

function placeOf({ placement }: MachineChoice): string {
  if (typeof placement === "string") return PLACES[placement];
  const { bytes } = placement.will_copy;
  return bytes === null ? "will copy" : `will copy · ${size(bytes)}`;
}

/** What has to be known about the source before the thread starts. */
function Source({ question, act }: { question: StartQuestion; act: Act }) {
  const name = useNames();
  const answer = (answer: SourceAnswer) => act({ answer });
  if ("copy" in question) {
    const { from, files, bytes, warnings, question: more } = question.copy;
    return (
      <Dialog title="Copy the project?" close={() => answer("no")}>
        {[`${files} files, ${size(bytes)}, from ${name(from)}`, ...warnings, more].map(
          (line, index) => line && <p key={index}>{line}</p>,
        )}
        <Decide close={() => answer("no")} yes="Copy and start" go={() => answer("copy")} />
      </Dialog>
    );
  }
  return (
    <Pick
      title="Copy from another copy?"
      note="It may be older or differ."
      options={question.choose_source.copies.map(({ machine, copied_at }) => ({
        key: machine,
        label: name(machine),
        detail: new Date(copied_at).toLocaleString(),
      }))}
      pick={(machine) => answer({ from: { machine } })}
      close={() => answer("no")}
    />
  );
}

type Picking = "project" | "machine" | "model";

function Picker({ of, form, act, close }: { of: Picking; form: NewThread; act: Act; close: () => void }) {
  const name = useNames();
  const projects = useView(({ projects }) => projects);
  const pick = (act_: (key: string) => NewThreadAction) => (key: string) => {
    close();
    act(act_(key));
  };
  switch (of) {
    case "project": {
      const none = { key: "", label: "No project", detail: "an empty folder of its own", chosen: form.project === null };
      const all = projects.map(({ id, name: label, machine, path }) => ({
        key: id,
        label,
        detail: `${name(machine)}:${path}`,
        chosen: id === form.project,
      }));
      const choose = pick((id) => ({ project: { project: id || null } }));
      return <Pick title="Project" options={[none, ...all]} pick={choose} close={close} />;
    }
    case "machine": {
      const options = form.machines.map((choice) => ({
        key: choice.machine,
        label: choice.name,
        detail: placeOf(choice),
        chosen: choice.machine === form.machine,
      }));
      return <Pick title="Machine" options={options} pick={pick((machine) => ({ machine: { machine } }))} close={close} />;
    }
    case "model": {
      const first = { key: "", label: DEFAULT_MODEL, chosen: form.model === null };
      const all = (form.models ?? []).map(({ id, provider }) => ({
        key: id,
        label: id,
        section: provider,
        chosen: id === form.model,
      }));
      return (
        <Pick
          title="Model"
          options={[first, ...all]}
          {...(!form.models && { note: form.problem ?? "Asking the machine for its models…" })}
          action={{ label: "Refresh", run: () => act({ models: { refresh: true } }) }}
          pick={pick((id) => ({ model: { model: id || null } }))}
          close={close}
        />
      );
    }
  }
}

function Form({ form, act }: { form: NewThread; act: Act }) {
  const [picking, setPicking] = useState<Picking>();
  const project = useView(({ projects }) => projects.find(({ id }) => id === form.project)?.name);
  const take = (choice: number) => act({ take: { choice } });
  const { shown, at, press } = useChoices(form.choices, take);
  const place = form.machines.find(({ machine }) => machine === form.machine);
  const where = place ? [place.name, placeOf(place)].filter(Boolean).join(" · ") : "…";
  return (
    <>
      <div className="fields">
        <button type="button" onClick={() => setPicking("project")}>
          <span className="dim">Project</span> {project ?? "No project"} ▾
        </button>
        <button type="button" onClick={() => setPicking("machine")} disabled={!place}>
          <span className="dim">Machine</span> {where} ▾
        </button>
        <button
          type="button"
          disabled={!place}
          onClick={() => {
            act({ models: { refresh: false } });
            setPicking("model");
          }}
        >
          <span className="dim">Model</span> {form.model ?? DEFAULT_MODEL} ▾
        </button>
      </div>
      {form.warnings.map((warning) => (
        <p key={warning} className="warning">
          {warning}
        </p>
      ))}
      {form.problem && (
        <p className="problem" role="alert">
          {form.problem}
        </p>
      )}
      <TextField
        field={form.field}
        write={(write) => act({ write })}
        data-first
        autoFocus
        rows={5}
        placeholder="What should be done? @project: and @node: choose too."
        aria-label="Message"
        onKeyDown={(event) => {
          if (event.nativeEvent.isComposing || event.shiftKey) return;
          const isStart = event.key === "Enter" && !isTouch();
          if (press(event.key)) event.preventDefault();
          else if (isStart) {
            event.preventDefault();
            act("start");
          }
        }}
      />
      <Completions choices={shown} at={at} take={take} />
      <div className="choices">
        <button type="button" className="good" disabled={form.is_starting} onClick={() => act("start")}>
          {form.is_starting ? "Starting…" : "Start"}
        </button>
      </div>
      {picking && <Picker of={picking} form={form} act={act} close={() => setPicking(undefined)} />}
      {form.question && <Source question={form.question} act={act} />}
    </>
  );
}

export function New({ project, back }: { project: string | null; back: () => void }) {
  const shell = useShell();
  const form = useView(({ new_thread }) => new_thread);
  const act: Act = (act) => shell.act({ new_thread: act });
  useEffect(() => {
    act({ open: { project } });
    return () => act("close");
  }, [shell, project]);
  return (
    <section className="new" aria-label="New thread">
      <header className="top">
        <button type="button" className="quiet back" aria-label="Back" onClick={back}>
          ‹
        </button>
        <h1>New thread</h1>
      </header>
      {form && <Form form={form} act={act} />}
    </section>
  );
}
