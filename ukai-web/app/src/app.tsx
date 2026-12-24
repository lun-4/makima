// The page. Whatever the address has behind its `#` lets a browser in, so it is taken away before
// anything else happens: it stays in no history and no screenshot.

import { StrictMode, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { Daemon } from "./daemon.ts";
import look from "./generated/look.ts";
import type { NodeInfo, ProjectInfo } from "./generated/ukai.ts";
import { NO_RELAY, Phone, readTicket } from "./phone.ts";
import { textOf } from "./rpc.ts";
import { useStore } from "./ui/store.ts";
import { Thread } from "./thread.ts";
import { Machines, Projects, Threads } from "./ui/lists.tsx";
import { New } from "./ui/new.tsx";
import { Confirm, Pick, type Question, size, useSeconds } from "./ui/parts.tsx";
import { ThreadView } from "./ui/thread.tsx";

const behind = decodeURIComponent(location.hash.slice(1));
if (location.hash) history.replaceState(null, "", location.pathname + location.search);
const code = /^login=([0-9a-f]+)$/.exec(behind)?.[1];
const ticket = readTicket(behind);
const isLocal = ["127.0.0.1", "localhost"].includes(location.hostname);
const isPhone = !code && (ticket !== undefined || Phone.stored("") !== undefined || !isLocal);

for (const [name, color] of Object.entries({ background: look.background, foreground: look.foreground })) {
  document.documentElement.style.setProperty(`--${name}`, `rgb(${color.join(" ")})`);
}

const daemon = new Daemon(isPhone);

type View = { tab: "threads" | "projects" | "machines"; open?: { new: string | null } | { thread: string } };
const TABS: [View["tab"], string][] = [
  ["threads", "Threads"],
  ["projects", "Projects"],
  ["machines", "Machines"],
];

/** What is on screen, so that the phone's back button works. */
function useView(): [View, (view: View) => void] {
  const [view, setView] = useState<View>((history.state as View | null) ?? { tab: "threads" });
  useEffect(() => {
    const back = (event: PopStateEvent) => setView((event.state as View | null) ?? { tab: "threads" });
    addEventListener("popstate", back);
    return () => removeEventListener("popstate", back);
  }, []);
  const go = (next: View) => {
    history.pushState(next, "");
    setView(next);
  };
  return [view, go];
}

function Enroll() {
  const [text, setText] = useState("");
  const [name, setName] = useState(daemon.name);
  const [problem, setProblem] = useState("");
  const [busy, setBusy] = useState(false);
  const found = readTicket(text) ?? ticket;
  const trouble = found && !found.relay ? NO_RELAY : problem;
  const enroll = () => {
    if (!found || busy) return;
    setBusy(true);
    setProblem("");
    daemon.rename(name);
    daemon.enroll(found).catch((error) => {
      setBusy(false);
      setProblem(textOf(error));
    });
  };
  return (
    <main className="gate">
      <h1>ukai</h1>
      <p>Make this phone one of your devices, and use the threads of all your machines from here.</p>
      {!ticket?.relay && (
        <>
          <p className="dim">
            Run <code>makima ukai invite</code> on one of your machines and scan the code, or paste its text:
          </p>
          <textarea rows={4} value={text} aria-label="Ticket" onChange={(event) => setText(event.target.value)} />
        </>
      )}
      <label>
        What your other devices call it
        <input value={name} onChange={(event) => setName(event.target.value)} />
      </label>
      {trouble && (
        <p className="problem" role="alert">
          {trouble}
        </p>
      )}
      <button type="button" className="good" disabled={!found?.relay || busy} onClick={enroll}>
        {busy ? "Connecting…" : "Connect"}
      </button>
      <p className="dim">Whoever has this phone can run commands on your machines. If you lose it, revoke it.</p>
    </main>
  );
}

function Gate({ reason }: { reason: string }) {
  if (isPhone) {
    return reason ? (
      <main className="gate">
        <h1>ukai</h1>
        <p role="alert">{reason}</p>
        <button
          type="button"
          onClick={() => {
            Phone.forget();
            location.reload();
          }}
        >
          Start over with a new code
        </button>
      </main>
    ) : (
      <Enroll />
    );
  }
  return (
    <main className="gate">
      <h1>ukai</h1>
      {reason && <p role="alert">{reason}</p>}
      <p>
        This browser is not logged in. Run <code>makima ukai web</code> and open the address that it prints.
      </p>
    </main>
  );
}

function Contact() {
  const { contact } = daemon;
  useSeconds(contact.kind === "lost");
  if (contact.kind !== "lost") return null;
  const seconds = Math.floor((Date.now() - contact.since) / 1000);
  return (
    <p className="trouble" role="alert">
      No connection to your {isPhone ? "machines" : "daemon"} for {seconds} s: {contact.reason}. Trying again.
    </p>
  );
}

/** One thread at a time is followed, as each one costs a connection. */
function useThread(id: string | undefined): Thread | undefined {
  const [thread, setThread] = useState<Thread>();
  const known = id !== undefined && daemon.thread(id) !== undefined;
  useEffect(() => {
    const info = id === undefined ? undefined : daemon.thread(id);
    if (!known || !info) return;
    const opened = new Thread(daemon, info);
    setThread(opened);
    return () => {
      opened.leave();
      setThread(undefined);
    };
  }, [id, known]);
  return thread?.id === id ? thread : undefined;
}

/** What the open thread wants of the page around it. */
function Following({ thread, go }: { thread: Thread; go: (view: View) => void }) {
  const { wants, windowTitle, info } = useStore(thread);
  useEffect(() => {
    if (!wants) return;
    thread.wants = undefined;
    const project = thread.info?.project ?? null;
    go({ tab: "threads", open: wants === "new" ? { new: project } : wants });
  });
  const title = windowTitle || info?.title;
  useEffect(() => {
    document.title = title ? `${title} · ukai` : "ukai";
    return () => {
      document.title = "ukai";
    };
  }, [title]);
  return null;
}

function App() {
  useStore(daemon);
  const [view, go] = useView();
  const [ask, setAsk] = useState<Question>();
  const [copying, setCopying] = useState<ProjectInfo>();
  const open = view.open;
  const thread = useThread(open && "thread" in open ? open.thread : undefined);
  useEffect(() => {
    const wake = () => {
      if (document.visibilityState !== "visible") return;
      daemon.nudge();
      thread?.nudge();
    };
    document.addEventListener("visibilitychange", wake);
    addEventListener("online", wake);
    return () => {
      document.removeEventListener("visibilitychange", wake);
      removeEventListener("online", wake);
    };
  }, [thread]);
  const { said } = daemon;
  useEffect(() => {
    if (!said) return;
    const timer = setTimeout(() => daemon.hush(), said.bad ? 15_000 : 6000);
    return () => clearTimeout(timer);
  }, [said]);

  if (daemon.contact.kind === "out") return <Gate reason={daemon.contact.reason} />;
  if (daemon.contact.kind === "looking") {
    return (
      <main className="gate">
        <h1>ukai</h1>
        <p>Connecting…</p>
      </main>
    );
  }
  const list = () => go({ tab: view.tab });
  const show = (id: string) => go({ tab: "threads", open: { thread: id } });
  const copyTo = async (project: ProjectInfo, to: string) => {
    try {
      const plan = await daemon.ask("_ukai/transfer/plan", { project: project.id, to, from: null });
      const start = () =>
        void daemon.tell("_ukai/transfer/start", { project: project.id, to, from: plan.from });
      setAsk({
        title: `Copy ${project.name} to ${daemon.machine(to)}?`,
        text: [
          `${plan.files} files, ${size(plan.bytes)}, from ${daemon.machine(plan.from)} to ${plan.path}`,
          ...plan.warnings,
          plan.confirm ?? "",
        ].filter(Boolean),
        yes: "Copy",
        then: start,
      });
    } catch (error) {
      daemon.complain(error);
    }
  };
  const hasIt = ({ primary, copies }: ProjectInfo, node: NodeInfo) =>
    primary.machine === node.id || copies.some((copy) => copy.place.machine === node.id);
  return (
    <>
      <div className={open ? "app opened" : "app"}>
        <nav className="side" aria-label="Lists">
          <header className="top">
            <div className="tabs" role="tablist">
              {TABS.map(([tab, name]) => (
                <button
                  key={tab}
                  type="button"
                  role="tab"
                  aria-selected={tab === view.tab}
                  onClick={() => go({ tab, ...(open && { open }) })}
                >
                  {name}
                </button>
              ))}
            </div>
            <button type="button" className="good" onClick={() => go({ tab: "threads", open: { new: null } })}>
              New
            </button>
          </header>
          <Contact />
          {daemon.warning && <p className="warning">{daemon.warning}</p>}
          <div className="scroll">
            {view.tab === "threads" && <Threads daemon={daemon} open={show} shown={thread?.id} ask={setAsk} />}
            {view.tab === "projects" && (
              <Projects
                daemon={daemon}
                ask={setAsk}
                copyTo={setCopying}
                start={(project) => go({ tab: "projects", open: { new: project } })}
              />
            )}
            {view.tab === "machines" && <Machines daemon={daemon} ask={setAsk} />}
          </div>
        </nav>
        <main className="main">
          {open && "new" in open && (
            <New
              key={open.new ?? ""}
              daemon={daemon}
              project={open.new ?? undefined}
              ask={setAsk}
              started={show}
              back={list}
            />
          )}
          {open && "thread" in open && thread && (
            <ThreadView key={thread.id} thread={thread} back={list} ask={setAsk} />
          )}
          {open && "thread" in open && !thread && (
            <div className="gate">
              <p>This thread is not there.</p>
              <button type="button" onClick={list}>
                Back
              </button>
            </div>
          )}
          {!open && <p className="empty">Open a thread, or start a new one.</p>}
        </main>
      </div>
      {thread && <Following key={thread.id} thread={thread} go={go} />}
      {said && (
        <div className={said.bad ? "said bad" : "said"} role={said.bad ? "alert" : "status"}>
          <span className="pre">{said.text}</span>
          {said.thread && said.thread.id !== thread?.id && (
            <button type="button" onClick={() => said.thread && show(said.thread.id)}>
              Open
            </button>
          )}
          <button type="button" className="quiet" aria-label="Dismiss" onClick={() => daemon.hush()}>
            ✕
          </button>
        </div>
      )}
      {copying && (
        <Pick
          title={`Copy ${copying.name} to`}
          options={daemon.nodes
            .filter((node) => node.online && !node.client_only && !hasIt(copying, node))
            .map((node) => ({ key: node.id, label: node.name }))}
          pick={(to) => {
            setCopying(undefined);
            void copyTo(copying, to);
          }}
          close={() => setCopying(undefined)}
        />
      )}
      {ask && <Confirm ask={ask} close={() => setAsk(undefined)} />}
    </>
  );
}

daemon.logIn(code);
const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}
