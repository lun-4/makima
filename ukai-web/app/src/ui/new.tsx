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
import { type Option, Pick, type Question, size } from "./parts.tsx";

const PLACES: Record<MachineChoice["place"], string> = {
  primary: "primary",
  has_copy: "has copy",
  will_copy: "will copy",
  scratch: "",
  offline: "offline",
};
/** A whole mention with a blank after it, which leaves the text and becomes a choice. */
const MENTION = /@(project|node):("[^"]+"|\S+)\s/;

type Picking = { title: string; options: Option[]; pick: (key: string) => void; note?: string };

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
  const [copy, setCopy] = useState("");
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
  useEffect(() => {
    setCopy("");
    if (!copies || !route?.project) return;
    let current = true;
    const plan = { project: route.project, to: route.machine, from: null };
    daemon.ask<CopyPlan>("_ukai/transfer/plan", plan).then(
      ({ bytes }) => current && setCopy(size(bytes)),
      (error) => current && setCopy(textOf(error)),
    );
    return () => {
      current = false;
    };
  }, [daemon, copies, route?.project, route?.machine]);
  // Another machine has other models.
  useEffect(() => setModel(null), [route?.machine]);

  const type = (value: string) => {
    setText(value);
    const mention = MENTION.exec(value);
    if (!mention) return;
    const rest = value.slice(0, mention.index) + value.slice(mention.index + mention[0].length);
    void choose({ project, machine }, mention[0]).then((found) => found && setText(rest));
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
  const pickMachine = () =>
    setPicking({
      title: "Machine",
      options: (route?.machines ?? []).map((choice) => ({
        key: choice.machine,
        label: choice.name,
        detail: PLACES[choice.place],
        chosen: choice.machine === route?.machine,
      })),
      pick: (id) => void choose({ project, machine: id }),
    });
  const pickModel = () => {
    const first = { key: "", label: "The machine's default", chosen: model === null };
    const show = (options: Option[], note?: string) =>
      setPicking({
        title: "Model",
        options: [first, ...options],
        pick: (id) => setModel(id || null),
        ...(note && { note }),
      });
    show([], "Asking the machine for its models…");
    const params = { machine: route?.machine ?? null, refresh: false };
    const fill = (options: Option[], note?: string) =>
      // Not when the user closed it, or picks something else by now.
      setPicking((now) => now?.title === "Model" ? { ...now, options: [first, ...options], note: note ?? "" } : now);
    daemon.ask<ModelInfo[]>("_ukai/models/list", params).then(
      (models) =>
        fill(models.map(({ id, provider }) => ({ key: id, label: id, section: provider, chosen: id === model }))),
      (error) => fill([], textOf(error)),
    );
  };

  const where = place ? [daemon.machine(place.machine), PLACES[place.place], copy].filter(Boolean).join(" · ") : "…";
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
        <button type="button" onClick={pickModel} disabled={!route}>
          <span className="dim">Model</span> {model ?? "The machine's default"} ▾
        </button>
      </div>
      {route?.warning && <p className="warning">{route.warning}</p>}
      {problem && (
        <p className="problem" role="alert">
          {problem}
        </p>
      )}
      <textarea
        data-first
        autoFocus
        rows={5}
        value={text}
        placeholder="What should be done? @project: and @node: choose too."
        aria-label="Message"
        onChange={(event) => type(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter" && !event.shiftKey && !isTouch() && !event.nativeEvent.isComposing) {
            event.preventDefault();
            void send();
          }
        }}
      />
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
