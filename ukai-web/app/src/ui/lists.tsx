import { useEffect, useState } from "react";
import type { Daemon } from "../daemon.ts";
import type {
  CommandInfo,
  CopyInfo,
  Invitation,
  NodeInfo,
  ProjectInfo,
  ThreadInfo,
} from "../generated/ukai.ts";
import { Dialog, Pick, QrCode, type Question, age } from "./parts.tsx";
import { Fates } from "../revocation.ts";
import { relocation } from "./thread.tsx";

type Ask = (question: Question) => void;

export function stateOf(thread: ThreadInfo): [text: string, look: string] {
  const { state } = thread;
  if (!thread.online) return ["offline", "away"];
  if (thread.folder_missing) return ["its folder is gone", "bad"];
  switch (state.state) {
    case "copying":
      return [`copying ${state.total ? Math.floor((state.bytes * 100) / state.total) : 0}%`, "works"];
    case "waiting":
      return [state.on === "permission" ? "asks permission" : "asks a question", "waits"];
    case "failed":
      return [`failed: ${state.reason}`, "bad"];
    case "working":
      return ["working", "works"];
    case "idle":
      if (!thread.jobs) return ["idle", ""];
      return [thread.jobs === 1 ? "1 job running" : `${thread.jobs} jobs running`, ""];
    default:
      return [state.state, ""];
  }
}

export function Threads(props: {
  daemon: Daemon;
  open: (id: string) => void;
  shown: string | undefined;
  ask: Ask;
}) {
  const { daemon, ask } = props;
  if (!daemon.threads.length) return <p className="empty">No threads yet.</p>;
  const stop = (thread: ThreadInfo) =>
    ask({
      title: "Stop the thread?",
      text: [thread.title, "What it does now is cut off, jobs in the background too. The next message goes on from there."],
      yes: "Stop",
      then: () =>
        void daemon.tell("_ukai/threads/stop", { machine: thread.machine, thread: thread.id }, "Stopped"),
    });
  const remove = (thread: ThreadInfo) =>
    ask({
      title: "Delete the thread?",
      text: [thread.title, "Everything that was said in it is gone for good. The files it worked on stay."],
      yes: "Delete",
      bad: true,
      then: () =>
        void daemon.tell("_ukai/threads/delete", { machine: thread.machine, thread: thread.id }, "Deleted"),
    });
  return (
    <ul className="rows">
      {daemon.threads.map((thread) => {
        const [state, look] = stateOf(thread);
        const project = daemon.project(thread.project)?.name;
        const runs = ["idle", "working", "waiting"].includes(thread.state.state);
        return (
          <li key={thread.id} className={[look, thread.id === props.shown && "at"].filter(Boolean).join(" ")}>
            <button type="button" className="row-main" disabled={!thread.online} onClick={() => props.open(thread.id)}>
              <span className="name">{thread.title.trim() || "(nothing said yet)"}</span>
              <span className="dim">
                {[project, daemon.machine(thread.machine)].filter(Boolean).join(" · ")}
              </span>
              <span className="state">{state}</span>
              <span className="dim age">{age(thread.updated_at)}</span>
            </button>
            {thread.online && (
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

export function Projects(props: {
  daemon: Daemon;
  ask: Ask;
  copyTo: (project: ProjectInfo) => void;
  start: (project: string) => void;
}) {
  const { daemon, ask } = props;
  const add = () =>
    ask({
      title: "Add a project",
      text: [`A folder on ${daemon.machine(daemon.welcome?.node ?? "")}:`],
      input: "",
      yes: "Add",
      then: (path) => void daemon.tell("_ukai/projects/add", { path, name: null }, `${path} is a project now`),
    });
  const promote = (project: ProjectInfo, copy: CopyInfo) => {
    const { machine, path } = copy.place;
    const name = daemon.machine(machine);
    ask({
      title: "Make it the primary?",
      text: [
        `${name}:${path}`,
        `New threads and copies of ${project.name} start from there. The folder on ${daemon.machine(project.primary.machine)} becomes a copy and stays as it is.`,
      ],
      yes: "Make primary",
      then: () => void daemon.tell("_ukai/projects/make_primary", { project: project.id, machine }),
    });
  };
  const remove = (project: ProjectInfo, copy: CopyInfo) => {
    const { machine, path } = copy.place;
    ask({
      title: "Remove the copy?",
      text: [
        `${daemon.machine(machine)}:${path}`,
        copy.created_by_ukai
          ? "This folder and everything in it is deleted."
          : "ukai did not make this folder, so it stays.",
      ],
      yes: "Remove",
      bad: true,
      then: () => void daemon.tell("_ukai/projects/remove_copy", { project: project.id, machine, path }),
    });
  };
  const forget = (project: ProjectInfo) =>
    ask({
      title: "Forget the project?",
      text: [project.name, "Every folder stays where it is, on all machines."],
      yes: "Forget",
      bad: true,
      then: () => void daemon.tell("_ukai/projects/remove", { project: project.id }),
    });
  return (
    <div className="cards">
      {daemon.projects.map((project) => {
        const { primary, copies, missing } = project;
        const gone = (machine: string) => missing.includes(machine);
        const coming = [...daemon.copies.values()].filter((copy) => copy.project === project.id);
        const again = (to: string) =>
          void daemon.tell("_ukai/transfer/start", { project: project.id, to, from: null });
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
                <strong>{daemon.machine(primary.machine)}</strong> primary
              </span>
              <span className="path dim">{primary.path}</span>
              {gone(primary.machine) && <span className="bad-text">its folder is gone</span>}
              <span className="actions">
                <button type="button" className="quiet" onClick={() => ask(relocation(daemon, project))}>
                  Relocate
                </button>
              </span>
            </div>
            {copies.map((copy) => {
              const { machine, path } = copy.place;
              return (
                <div key={machine} className="place">
                  <span>
                    <strong>{daemon.machine(machine)}</strong> copied {date(copy.copied_at_ms)} from{" "}
                    {daemon.machine(copy.from)}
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
                    <button type="button" className="quiet" onClick={() => remove(project, copy)}>
                      Remove
                    </button>
                  </span>
                </div>
              );
            })}
            {coming.map(({ machine, text }) => (
              <div key={machine} className="place">
                <span>
                  <strong>{daemon.machine(machine)}</strong> {text}
                </span>
              </div>
            ))}
          </article>
        );
      })}
      {!daemon.projects.length && <p className="empty">No projects yet.</p>}
      <button type="button" onClick={add}>
        Add a folder
      </button>
    </div>
  );
}

/** Shows what lets a device in, until one that was not {@link known} is there. */
function AddDevice(props: { daemon: Daemon; invitation: Invitation; known: string[]; close: () => void }) {
  const { daemon, invitation, known, close } = props;
  const newcomer = daemon.nodes.find((node) => !known.includes(node.id));
  useEffect(() => {
    if (!newcomer) return;
    daemon.say(`${newcomer.name} is one of your devices now`);
    close();
  }, [newcomer?.id]);
  const command = `makima daemon enroll ${invitation.ticket}`;
  const copy = () =>
    void navigator.clipboard.writeText(command).then(() => daemon.say("Copied"), daemon.complain);
  return (
    <Dialog title="Add a device" close={close}>
      <div className="invitation">
        {invitation.qr.length > 0 && <QrCode rows={invitation.qr} label="QR code that adds a device" />}
        <p>
          <b>A phone:</b> scan the code with the ukai app
          {invitation.url ? " or the camera." : ", or paste the command below into the web client there."}
        </p>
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

export function Machines({ daemon, ask }: { daemon: Daemon; ask: Ask }) {
  const [commands, setCommands] = useState<CommandInfo[]>();
  const [invited, setInvited] = useState<{ invitation: Invitation; known: string[] }>();
  const [inviting, setInviting] = useState(false);
  const revoke = async (node: NodeInfo) => {
    // A machine that was shut out before may have no name here.
    const fates = new Fates((id) => `${daemon.machine(id)} (${id.slice(0, 8)})`);
    // Whoever stays takes others along, and what those had revoked is no question any more.
    const checks = (checked: string[]) =>
      fates.next(checked, (keep_nodes, decline_revocations) =>
        daemon.ask("_ukai/nodes/impact", { node: node.id, keep_nodes, decline_revocations }),
      );
    try {
      const first = await checks([]);
      const letsIn = fates.introduces;
      ask({
        title: `Revoke ${node.name}?`,
        text: [
          "It is shut out of all your machines for good. What it has open ends at once.",
          ...(letsIn ? ["What came in through it goes with it, unless you keep it."] : []),
          ...(first.length ? ["What was revoked by those that go stays out, unless you let it back in."] : []),
        ],
        checks: first,
        recheck: checks,
        yes: "Revoke",
        bad: true,
        then: (_, checked) => {
          const keep_nodes = fates.kept(checked);
          const decline_revocations = fates.declined(checked);
          void daemon.tell(
            "_ukai/nodes/revoke",
            { node: node.id, keep_nodes, decline_revocations },
            `${node.name} is shut out`,
          );
        },
      });
    } catch (error) {
      daemon.complain(error);
    }
  };
  const add = async () => {
    const known = daemon.nodes.map((node) => node.id);
    setInviting(true);
    try {
      const invitation = await daemon.ask("_ukai/nodes/invite", {});
      if (!invitation.qr) throw new Error("the daemon has an older version of ukai: update makima there");
      setInvited({ invitation, known });
    } catch (error) {
      daemon.complain(error);
    } finally {
      setInviting(false);
    }
  };
  const listCommands = async () => {
    try {
      const found = await daemon.ask("_ukai/commands/list", {});
      if (found.length) setCommands(found);
      else daemon.say("No plugin of the daemon has a command.");
    } catch (error) {
      daemon.complain(error);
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
        void daemon
          .ask("_ukai/commands/run", { name, arguments: text })
          .then((shown) => daemon.say(shown || "Done"), daemon.complain),
    });
  };
  const forget = () =>
    ask({
      title: "Forget everything here?",
      text: ["This browser needs a new address or ticket after that. To shut a lost phone out, revoke it on another device."],
      yes: "Forget",
      bad: true,
      then: () => daemon.forget(),
    });
  return (
    <div className="cards">
      <ul className="rows">
        {daemon.nodes.map((node) => (
          <li key={node.id} className={node.online ? "" : "away"}>
            <span className="row-main">
              <span className="name">{node.name}</span>
              <span className="dim path">{node.id.slice(0, 16)}</span>
              <span className="state">
                {[node.client_only && "phone", node.this ? "answers here" : node.online ? "online" : "offline"]
                  .filter(Boolean)
                  .join(", ")}
              </span>
            </span>
            {!node.this && (
              <span className="actions">
                <button type="button" className="quiet" onClick={() => void revoke(node)}>
                  Revoke
                </button>
              </span>
            )}
          </li>
        ))}
      </ul>
      {invited && <AddDevice {...invited} daemon={daemon} close={() => setInvited(undefined)} />}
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
        <input defaultValue={daemon.name} onBlur={(event) => daemon.rename(event.target.value)} />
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
