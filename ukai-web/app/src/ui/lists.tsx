import { useEffect, useState } from "react";
import type { Project, ProjectCopy, Thread } from "../generated/core.ts";
import { type CommandInfo, type Invitation, WORK_NOT_KNOWN } from "../generated/ukai.ts";
import { textOf } from "../shell.ts";
import { Decide, Dialog, Pick, QrCode, type Question, age } from "./parts.tsx";
import { relocation } from "./thread.tsx";
import { useNames, useShell, useView } from "./use.ts";

type Ask = (question: Question) => void;

const STATES = {
  resting: ["resting", ""],
  idle: ["idle", ""],
  working: ["working", "works"],
  waits_for_permission: ["asks permission", "waits"],
  waits_for_answer: ["asks a question", "waits"],
} as const;

function percent(bytes: number, total: number): string {
  return `copying ${total ? Math.min(100, Math.floor((bytes * 100) / total)) : 0}%`;
}

function stateOf({ is_online, is_read_only, state, jobs }: Thread): readonly [text: string, look: string] {
  if (!is_online) return ["offline", "away"];
  if (is_read_only) return ["its folder is gone", "bad"];
  if (typeof state === "object") {
    if ("failed" in state) return [`failed: ${state.failed.reason}`, "bad"];
    return [percent(state.copying.bytes, state.copying.total), "works"];
  }
  if (state === "idle" && jobs) return [jobs === 1 ? "1 job running" : `${jobs} jobs running`, ""];
  return STATES[state];
}

export function Threads({ open, shown, ask }: { open: (id: string) => void; shown: string | undefined; ask: Ask }) {
  const shell = useShell();
  const name = useNames();
  const threads = useView(({ threads }) => threads);
  const projects = useView(({ projects }) => projects);
  if (!threads.length) return <p className="empty">No threads yet.</p>;
  const stop = ({ machine, id, title }: Thread) =>
    ask({
      title: "Stop the thread?",
      text: [title, "What it does now is cut off, jobs in the background too. The next message goes on from there."],
      yes: "Stop",
      then: () => void shell.do("_ukai/threads/stop", { machine, thread: id }, "Stopped"),
    });
  const remove = ({ machine, id, title }: Thread) =>
    ask({
      title: "Delete the thread?",
      text: [title, "Everything that was said in it is gone for good. The files it worked on stay."],
      yes: "Delete",
      bad: true,
      then: () => void shell.do("_ukai/threads/delete", { machine, thread: id }, "Deleted"),
    });
  return (
    <ul className="rows">
      {threads.map((thread) => {
        const [state, look] = stateOf(thread);
        const project = projects.find(({ id }) => id === thread.project)?.name;
        const runs = typeof thread.state === "string" && thread.state !== "resting";
        return (
          <li key={thread.id} className={[look, thread.id === shown && "at"].filter(Boolean).join(" ")}>
            <button type="button" className="row-main" onClick={() => open(thread.id)}>
              <span className="name">{thread.title.trim() || "(nothing said yet)"}</span>
              <span className="dim">{[project, name(thread.machine)].filter(Boolean).join(" · ")}</span>
              <span className="state">{state}</span>
              <span className="dim age">{age(thread.updated_at)}</span>
            </button>
            {thread.is_online && (
              <span className="actions">
                {runs && (
                  <button type="button" className="quiet" onClick={() => stop(thread)}>
                    Stop
                  </button>
                )}
                <button type="button" className="quiet" onClick={() => remove(thread)}>
                  Delete
                </button>
              </span>
            )}
          </li>
        );
      })}
    </ul>
  );
}

function date(ms: number): string {
  return new Date(ms).toLocaleString([], { dateStyle: "medium", timeStyle: "short" });
}

export function Projects(props: { ask: Ask; copyTo: (project: Project) => void; start: (project: string) => void }) {
  const { ask } = props;
  const shell = useShell();
  const nameOf = useNames();
  const projects = useView(({ projects }) => projects);
  const answering = useView(({ machines }) => machines.find((machine) => machine.answers)?.name);
  /** The copy whose machine looks at what it has, as `machine:path`. */
  const [looking, setLooking] = useState<string>();
  const add = () =>
    ask({
      title: "Add a project",
      text: [`A folder on ${answering ?? "the machine that answers"}:`],
      input: "",
      yes: "Add",
      then: (path) => void shell.do("_ukai/projects/add", { path, name: null }, `${path} is a project now`),
    });
  const promote = (project: Project, { machine, path }: ProjectCopy) => {
    const name = nameOf(machine);
    ask({
      title: "Make it the primary?",
      text: [
        `${name}:${path}`,
        `New threads and copies of ${project.name} start from there. The folder on ${nameOf(project.machine)} becomes a copy and stays as it is.`,
      ],
      yes: "Make primary",
      then: () => void shell.do("_ukai/projects/make_primary", { project: project.id, machine }),
    });
  };
  const remove = async (project: Project, { machine, path, is_made_by_ukai }: ProjectCopy) => {
    // The machine with the copy says what it has that may be nowhere else.
    const looked = shell.ask("_ukai/projects/look_at_copy", { project: project.id, machine, path });
    setLooking(`${machine}:${path}`);
    // Without an answer, as from a daemon too old to look, removing goes on.
    const work = await looked
      .catch((error: unknown) => `${WORK_NOT_KNOWN}: ${textOf(error)}.`)
      .finally(() => setLooking(undefined));
    ask({
      title: "Remove the copy?",
      text: [
        `${nameOf(machine)}:${path}`,
        work,
        is_made_by_ukai
          ? "This folder and everything in it is deleted."
          : "ukai did not make this folder, so it stays.",
      ],
      yes: "Remove",
      bad: true,
      then: () => void shell.do("_ukai/projects/remove_copy", { project: project.id, machine, path }),
    });
  };
  const forget = (project: Project) =>
    ask({
      title: "Forget the project?",
      text: [project.name, "Every folder stays where it is, on all machines."],
      yes: "Forget",
      bad: true,
      then: () => void shell.do("_ukai/projects/remove", { project: project.id }),
    });
  return (
    <div className="cards">
      {projects.map((project) => {
        const { machine: primary, path, copies, copying, missing } = project;
        const gone = (machine: string) => missing.includes(machine);
        const again = (to: string) =>
          void shell.do("_ukai/transfer/start", { project: project.id, to, from: null });
        return (
          <article key={project.id} className="card">
            <header>
              <h3>{project.name}</h3>
              <span className="actions">
                <button type="button" onClick={() => props.start(project.id)}>
                  New thread
                </button>
                <button type="button" onClick={() => props.copyTo(project)}>
                  Copy to…
                </button>
                <button type="button" className="quiet" onClick={() => forget(project)}>
                  Forget
                </button>
              </span>
            </header>
            <div className="place">
              <span>
                <strong>{nameOf(primary)}</strong> primary
              </span>
              <span className="path dim">{path}</span>
              {gone(primary) && <span className="bad-text">its folder is gone</span>}
              <span className="actions">
                <button type="button" className="quiet" onClick={() => ask(relocation(shell, nameOf(primary), project))}>
                  Relocate
                </button>
              </span>
            </div>
            {copies.map((copy) => {
              const { machine, path } = copy;
              return (
                <div key={machine} className="place">
                  <span>
                    <strong>{nameOf(machine)}</strong> copied {date(copy.copied_at)} from{" "}
                    {nameOf(copy.from)}
                  </span>
                  <span className="path dim">{path}</span>
                  {gone(machine) && <span className="bad-text">its folder is gone</span>}
                  <span className="actions">
                    {gone(machine) && (
                      <button type="button" onClick={() => again(machine)}>
                        Copy again
                      </button>
                    )}
                    <button type="button" className="quiet" onClick={() => promote(project, copy)}>
                      Make primary
                    </button>
                    <button
                      type="button"
                      className="quiet"
                      disabled={looking !== undefined}
                      onClick={() => void remove(project, copy)}
                    >
                      {looking === `${machine}:${path}` ? "Looking at what the copy has…" : "Remove"}
                    </button>
                  </span>
                </div>
              );
            })}
            {copying.map(({ machine, bytes, total }) => (
              <div key={machine} className="place">
                <span>
                  <strong>{nameOf(machine)}</strong> {percent(bytes, total)}
                </span>
              </div>
            ))}
          </article>
        );
      })}
      {!projects.length && <p className="empty">No projects yet.</p>}
      <button type="button" onClick={add}>
        Add a folder
      </button>
    </div>
  );
}

/** Shows what lets a device in, until one that was not {@link known} is there. */
function AddDevice(props: { invitation: Invitation; known: string[]; close: () => void }) {
  const { invitation, known, close } = props;
  const shell = useShell();
  const newcomer = useView(({ machines }) => machines.find((machine) => !known.includes(machine.id)));
  useEffect(() => {
    if (!newcomer) return;
    shell.store.say(`${newcomer.name} is one of your devices now`);
    close();
  }, [newcomer?.id]);
  const command = `makima ukai enroll ${invitation.ticket}`;
  const copy = () =>
    void navigator.clipboard.writeText(command).then(() => shell.store.say("Copied"), shell.complain);
  return (
    <Dialog title="Add a device" close={close}>
      <div className="invitation">
        {invitation.qr.length > 0 && <QrCode rows={invitation.qr} label="QR code that adds a device" />}
        <p>
          <b>A phone:</b> scan the code with the ukai app{invitation.url && " or the camera"}, or paste this into
          the web client there:
        </p>
        <code className="command">{invitation.url ?? invitation.phone_ticket}</code>
        <p>
          <b>A machine:</b> run this there, with a daemon running:
        </p>
        <code className="command">{command}</code>
        <p className="dim">This works once, for 10 minutes.</p>
      </div>
      <footer>
        <button type="button" onClick={copy}>
          Copy the command
        </button>
      </footer>
    </Dialog>
  );
}

/** What else changes when a machine is shut out. The core asks again after each choice. */
export function Revoking() {
  const shell = useShell();
  const revocation = useView(({ revocation }) => revocation);
  if (!revocation) return null;
  const { name, fates, goes_on, after_keeping, is_asking } = revocation;
  const close = () => shell.act({ revoke: "close" });
  return (
    <Dialog title={`Revoke ${name}?`} close={close}>
      <p>It is shut out of all your machines for good. What it has open ends at once. {goes_on}</p>
      {fates.length > 0 && (
        <>
          <p>
            Machines that only it leads to go with it for good, and what was revoked by those that go stays out,
            unless you say something else.
          </p>
          <div className="checks">
            {fates.map(({ key, label, is_kept }) => (
              <label key={key} className="check">
                <input
                  type="checkbox"
                  checked={is_kept}
                  onChange={({ target }) => shell.act({ revoke: { choose: { key, is_kept: target.checked } } })}
                />
                {label}
              </label>
            ))}
          </div>
          {after_keeping && <p>{after_keeping}</p>}
        </>
      )}
      <Decide close={close} yes="Revoke" go={() => shell.act({ revoke: "confirm" })} bad disabled={is_asking} />
    </Dialog>
  );
}

export function Machines({ ask }: { ask: Ask }) {
  const shell = useShell();
  const machines = useView(({ machines }) => machines);
  const own = useView(({ name }) => name);
  const [commands, setCommands] = useState<CommandInfo[]>();
  const [invited, setInvited] = useState<{ invitation: Invitation; known: string[] }>();
  const [inviting, setInviting] = useState(false);
  const add = async () => {
    const known = machines.map((machine) => machine.id);
    setInviting(true);
    try {
      const invitation = await shell.ask("_ukai/nodes/invite", {});
      if (!invitation.qr) throw new Error("the daemon has an older version of ukai: update makima there");
      setInvited({ invitation, known });
    } catch (error) {
      shell.complain(error);
    } finally {
      setInviting(false);
    }
  };
  const listCommands = async () => {
    try {
      const found = await shell.ask("_ukai/commands/list", {});
      if (found.length) setCommands(found);
      else shell.store.say("No plugin of the daemon has a command.");
    } catch (error) {
      shell.complain(error);
    }
  };
  const run = (name: string) => {
    const description = commands?.find((command) => command.name === name)?.description ?? "";
    setCommands(undefined);
    ask({
      title: name,
      text: [description, "Arguments, if it takes any:"].filter(Boolean),
      input: "",
      optional: true,
      yes: "Run",
      then: (text) =>
        void shell
          .ask("_ukai/commands/run", { name, arguments: text })
          .then((shown) => shell.store.say(shown || "Done"), shell.complain),
    });
  };
  const forget = () =>
    ask({
      title: "Forget everything here?",
      text: ["This browser needs a new address or ticket after that. To shut a lost phone out, revoke it on another device."],
      yes: "Forget",
      bad: true,
      then: () => shell.act("forget"),
    });
  return (
    <div className="cards">
      <ul className="rows">
        {machines.map(({ id, name, is_online, is_client, answers, problem }) => (
          <li key={id} className={is_online ? "" : "away"}>
            <span className="row-main">
              <span className="name">{name}</span>
              <span className="dim path">{id.slice(0, 16)}</span>
              <span className="state">
                {[is_client && "phone", answers ? "answers here" : is_online ? "online" : "offline"]
                  .filter(Boolean)
                  .join(", ")}
              </span>
              {problem && <span className="about">{problem}</span>}
            </span>
            {/* The daemon refuses it from a phone. */}
            {shell.isServed && !answers && (
              <span className="actions">
                <button
                  type="button"
                  className="quiet"
                  onClick={() => shell.act({ revoke: { open: { machine: id } } })}
                >
                  Revoke
                </button>
              </span>
            )}
          </li>
        ))}
      </ul>
      {invited && <AddDevice {...invited} close={() => setInvited(undefined)} />}
      <div className="choices">
        <button type="button" disabled={inviting} onClick={() => void add()}>
          Add a device
        </button>
        <button type="button" onClick={() => void listCommands()}>
          Commands
        </button>
        <button type="button" className="quiet" onClick={forget}>
          Forget this browser
        </button>
      </div>
      <label className="line">
        Others see this browser as
        <input
          key={own}
          defaultValue={own}
          onBlur={({ target }) => shell.act({ rename: { name: target.value } })}
        />
      </label>
      {commands && (
        <Pick
          title="Commands"
          options={commands.map(({ name, description }) => ({ key: name, label: name, detail: description }))}
          pick={run}
          close={() => setCommands(undefined)}
        />
      )}
    </div>
  );
}