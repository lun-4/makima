import { useEffect, useRef, useState } from "react";
import type { Daemon } from "../daemon.ts";
import {
  CONFIRM_CODE,
  type CopyInfo,
  type CopyPlan,
  type MachineChoice,
  type Message,
  type ModelInfo,
  type NewThread,
  PRIMARY_OFFLINE_CODE,
  type Route,
  type StartedThread,
} from "../generated/ukai.ts";
import { RpcError, textOf } from "../rpc.ts";
import { isTouch } from "./composer.tsx";
import { Completions, type Option, Pick, type Question, size } from "./parts.tsx";

const PLACES: Record<MachineChoice["place"], string> = {
  primary: "primary",
  has_copy: "has copy",
  will_copy: "will copy",
  scratch: "",
  offline: "offline",
};
/** A whole mention with a blank after it, which leaves the text and becomes a choice. */
const MENTION = /@(project|node):("[^"]+"|[^\s"]\S*)\s/;
/** One that is being typed. */
const BEGUN = /(?:^|\s)@((?:project|node):"[^"]*|\S*)$/;

type Picking = {
  title: string;
  options: Option[];
  pick: (key: string) => void;
  note?: string;
  action?: { label: string; run: () => void };
};
/** What copying a project takes, which is the same for each machine. */
type Copying = { project: string; bytes?: number; warnings: string[] };
type Candidate = { label: string; detail: string; insert: string };

/** Every project and machine as a mention that the daemon understands. */
function candidates(daemon: Daemon): Candidate[] {
  const { projects, nodes } = daemon;
  const mention = (kind: string, detail: string, all: { id: string; name: string }[], { id, name }: { id: string; name: string }) => {
    // A name that another one has too, or that cannot be quoted, says nothing.
    const isClear = !name.includes('"') && all.filter((other) => other.name === name).length === 1;
    const value = !isClear ? id : /\s/.test(name) ? `"${name}"` : name;
    return { label: `@${kind}:${isClear ? name : `${name} (${id})`}`, detail, insert: `@${kind}:${value}` };
  };
  const machines = nodes.filter((node) => !node.client_only);
  return [
    ...projects.map((project) => {
      const { machine, path } = project.primary;
      return mention("project", `${daemon.machine(machine)}:${path}`, projects, project);
    }),
    ...machines.map((node) => mention("node", node.online ? "" : "offline", nodes, node)),
  ];
}

export function New(props: {
  daemon: Daemon;
  project: string | undefined;
  ask: (question: Question) => void;
  started: (thread: string) => void;
  back: () => void;
}) {
  const { daemon, ask } = props;
  const [text, setText] = useState("");
  const [project, setProject] = useState<string | null>(props.project ?? null);
  const [machine, setMachine] = useState<string | null>(null);
  const [model, setModel] = useState<string | null>(null);
  const [route, setRoute] = useState<Route>();
  const [copying, setCopying] = useState<Copying>();
  const measured = useRef<string>(undefined);
  const [begun, setBegun] = useState<{ from: number; choices: Candidate[]; at: number }>();
  const input = useRef<HTMLTextAreaElement>(null);
  const [problem, setProblem] = useState("");
  const [starting, setStarting] = useState(false);
  const [picking, setPicking] = useState<Picking>();
  const asked = useRef(0);

  const follow = async (message: Message): Promise<Route | undefined> => {
    const question = ++asked.current;
    try {
      const found = await daemon.ask<Route>("_ukai/threads/route", { message });
      if (question !== asked.current) return undefined;
      setRoute(found);
      setProject(found.project);
      setMachine(found.machine_chosen ? found.machine : null);
      return found;
    } catch (error) {
      if (question === asked.current) setProblem(textOf(error));
      return undefined;
    }
  };
  const choose = (chosen: { project: string | null; machine: string | null }, said = "") => {
    setProblem("");
    const message = { text: said, ...chosen, machine_chosen: chosen.machine !== null };
    return follow(message);
  };
  useEffect(() => {
    void choose({ project, machine });
    // Only when the form opens. Later choices ask by themselves.
  }, []);

  const place = route?.machines.find((choice) => choice.machine === route.machine);
  const copies = place?.place === "will_copy";
  const plan = copying?.project === route?.project ? copying : undefined;
  /** Asks what a copy takes, once for each project. */
  const measure = () => {
    const of = route?.project;
    const to = route?.machines.find((choice) => choice.place === "will_copy")?.machine;
    if (!of || !to || measured.current === of) return;
    measured.current = of;
    daemon.ask<CopyPlan>("_ukai/transfer/plan", { project: of, to, from: null }).then(
      ({ bytes, warnings }) => measured.current === of && setCopying({ project: of, bytes, warnings }),
      (error) => {
        if (measured.current !== of) return;
        measured.current = undefined;
        setCopying({ project: of, warnings: [`The size of the copy is not known: ${textOf(error)}`] });
      },
    );
  };
  useEffect(() => {
    if (copies) measure();
  }, [copies, route?.project]);
  const placeOf = ({ place }: MachineChoice) =>
    place === "will_copy" && plan?.bytes !== undefined ? `${PLACES[place]} · ${size(plan.bytes)}` : PLACES[place];
  const machines = () =>
    (route?.machines ?? []).map((choice) => ({
      key: choice.machine,
      label: choice.name,
      detail: placeOf(choice),
      chosen: choice.machine === route?.machine,
    }));
  // The size may come while the machines are on screen.
  useEffect(() => {
    setPicking((now) => (now?.title === "Machine" ? { ...now, options: machines() } : now));
  }, [plan]);
  // Another machine has other models.
  useEffect(() => setModel(null), [route?.machine]);

  const type = (value: string, caret: number) => {
    setText(value);
    const query = BEGUN.exec(value.slice(0, caret))?.[1];
    const wanted = query?.replace('"', "").toLowerCase() ?? "";
    const choices =
      query === undefined ? [] : candidates(daemon).filter(({ label }) => label.toLowerCase().includes(wanted));
    setBegun(choices.length ? { from: caret - (query?.length ?? 0) - 1, choices, at: 0 } : undefined);
    const mention = MENTION.exec(value)?.[0];
    if (!mention) return;
    // More may have been typed until the answer comes.
    void choose({ project, machine }, mention).then((found) => found && setText((now) => now.replace(mention, "")));
  };
  const take = ({ insert }: Candidate) => {
    if (!begun) return;
    const rest = text.slice(input.current?.selectionStart ?? text.length);
    const start = `${text.slice(0, begun.from)}${insert} `;
    type(start + rest.replace(/^\s/, ""), start.length);
    input.current?.focus();
  };
  /** Whether the key was for the list of candidates. */
  const completes = (key: string): boolean => {
    if (!begun) return false;
    const { choices, at } = begun;
    const step = key === "ArrowDown" ? 1 : key === "ArrowUp" ? -1 : 0;
    const choice = choices[at];
    if (step) setBegun({ ...begun, at: (at + step + choices.length) % choices.length });
    else if (key === "Escape") setBegun(undefined);
    else if (choice && (key === "Enter" || key === "Tab")) take(choice);
    else return false;
    return true;
  };

  const start = async (thread: NewThread) => {
    setStarting(true);
    try {
      const { thread: id } = await daemon.ask<StartedThread>("_ukai/threads/start", { thread });
      props.started(id);
    } catch (error) {
      setStarting(false);
      const code = error instanceof RpcError ? error.code : 0;
      if (code === CONFIRM_CODE) {
        const plan = (error as RpcError).data as CopyPlan;
        ask({
          title: "Copy the project?",
          text: [
            `${plan.files} files, ${size(plan.bytes)}, from ${daemon.machine(plan.from)}`,
            ...plan.warnings,
            plan.confirm ?? "",
          ],
          yes: "Copy and start",
          then: () => void start({ ...thread, confirmed: true }),
        });
      } else if (code === PRIMARY_OFFLINE_CODE) {
        const sources = ((error as RpcError).data as CopyInfo[] | null) ?? [];
        setProblem(textOf(error));
        if (!sources.length) return;
        setPicking({
          title: "Copy from another copy?",
          note: "It may be older or differ.",
          options: sources.map((source) => ({
            key: source.place.machine,
            label: daemon.machine(source.place.machine),
            detail: new Date(source.copied_at_ms).toLocaleString(),
          })),
          pick: (from) => void start({ ...thread, from }),
        });
      } else {
        setProblem(textOf(error));
      }
    }
  };
  const send = async () => {
    if (!text.trim() || starting) return;
    setProblem("");
    const found = await choose({ project, machine }, text);
    if (!found) return;
    await start({
      machine: found.machine,
      project: found.project,
      cwd: null,
      model,
      prompt: found.text,
      from: null,
      confirmed: false,
    });
  };

  const pickProject = () =>
    setPicking({
      title: "Project",
      options: [
        { key: "", label: "No project", detail: "an empty folder of its own", chosen: project === null },
        ...daemon.projects.map(({ id, name, primary }) => ({
          key: id,
          label: name,
          detail: `${daemon.machine(primary.machine)}:${primary.path}`,
          chosen: id === project,
        })),
      ],
      pick: (id) => void choose({ project: id || null, machine }),
    });
  const pickMachine = () => {
    measure();
    setPicking({
      title: "Machine",
      options: machines(),
      pick: (id) => void choose({ project, machine: id }),
    });
  };
  const pickModel = (refresh: boolean) => {
    const first = { key: "", label: "The machine's default", chosen: model === null };
    const opened: Picking = {
      title: "Model",
      options: [first],
      pick: (id) => setModel(id || null),
      note: "Asking the machine for its models…",
    };
    setPicking(opened);
    const params = { machine: route?.machine ?? null, refresh };
    const action = { label: "Refresh", run: () => pickModel(true) };
    const fill = (options: Option[], note = "") =>
      // Not when the user closed it, or picks something else by now.
      setPicking((now) => (now === opened ? { ...opened, options: [first, ...options], note, action } : now));
    daemon.ask<ModelInfo[]>("_ukai/models/list", params).then(
      (models) =>
        fill(models.map(({ id, provider }) => ({ key: id, label: id, section: provider, chosen: id === model }))),
      (error) => fill([], textOf(error)),
    );
  };

  const where = place ? [daemon.machine(place.machine), placeOf(place)].filter(Boolean).join(" · ") : "…";
  return (
    <section className="new" aria-label="New thread">
      <header className="top">
        <button type="button" className="quiet back" aria-label="Back" onClick={props.back}>
          ‹
        </button>
        <h1>New thread</h1>
      </header>
      <div className="fields">
        <button type="button" onClick={pickProject}>
          <span className="dim">Project</span> {daemon.project(project)?.name ?? "No project"} ▾
        </button>
        <button type="button" onClick={pickMachine} disabled={!route}>
          <span className="dim">Machine</span> {where} ▾
        </button>
        <button type="button" onClick={() => pickModel(false)} disabled={!route}>
          <span className="dim">Model</span> {model ?? "The machine's default"} ▾
        </button>
      </div>
      {route?.warning && <p className="warning">{route.warning}</p>}
      {copies &&
        plan?.warnings.map((warning) => (
          <p key={warning} className="warning">
            {warning}
          </p>
        ))}
      {problem && (
        <p className="problem" role="alert">
          {problem}
        </p>
      )}
      <textarea
        ref={input}
        data-first
        autoFocus
        rows={5}
        value={text}
        placeholder="What should be done? @project: and @node: choose too."
        aria-label="Message"
        onChange={(event) => type(event.target.value, event.target.selectionStart)}
        onKeyDown={(event) => {
          if (event.nativeEvent.isComposing || event.shiftKey) return;
          if (completes(event.key)) {
            event.preventDefault();
          } else if (event.key === "Enter" && !isTouch()) {
            event.preventDefault();
            void send();
          }
        }}
      />
      {begun && <Completions choices={begun.choices} at={begun.at} take={take} />}
      <div className="choices">
        <button type="button" className="good" disabled={!text.trim() || starting} onClick={() => void send()}>
          {starting ? "Starting…" : "Start"}
        </button>
      </div>
      {picking && (
        <Pick
          key={picking.title}
          title={picking.title}
          options={picking.options}
          {...(picking.note && { note: picking.note })}
          {...(picking.action && { action: picking.action })}
          pick={(key) => {
            setPicking(undefined);
            picking.pick(key);
          }}
          close={() => setPicking(undefined)}
        />
      )}
    </section>
  );
}
