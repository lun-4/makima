// The page. Whatever the address has behind its `#` lets a browser in, so it is taken away before
// anything else happens: it stays in no history and no screenshot.

import { StrictMode, useCallback, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import type { Project } from "./generated/core.ts";
import look from "./generated/look.ts";
import { type Program, Shell, loadProgram, textOf } from "./shell.ts";
import type { Told } from "./store.ts";
import { Machines, Projects, Revoking, Threads } from "./ui/lists.tsx";
import { New } from "./ui/new.tsx";
import { Confirm, Passed, Pick, type Question, size } from "./ui/parts.tsx";
import { ThreadView } from "./ui/thread.tsx";
import { ShellContext, useNames, useShell, useView } from "./ui/use.ts";

/** Before a new core takes the place of one that ended. */
const AGAIN_MS = 1000;
const NOTICE_MS = 6000;
const ERROR_MS = 15_000;

const behind = decoded(location.hash.slice(1));
if (location.hash) history.replaceState(null, "", location.pathname + location.search);
// Whoever pastes an address into a page that is open already only changes this part of it.
addEventListener("hashchange", () => {
  if (location.hash) location.reload();
});

// A browser opens a file that is dropped beside the message in place of the page.
for (const name of ["dragover", "drop"]) addEventListener(name, (event) => event.preventDefault());

for (const [name, color] of Object.entries({ background: look.background, foreground: look.foreground })) {
  document.documentElement.style.setProperty(`--${name}`, `rgb(${color.join(" ")})`);
}

type View = { tab: "threads" | "projects" | "machines"; open?: { new: string | null } | { thread: string } };
const TABS: [View["tab"], string][] = [
  ["threads", "Threads"],
  ["projects", "Projects"],
  ["machines", "Machines"],
];

/** A damaged address as it is, so that the core can say what is wrong with it. */
function decoded(text: string): string {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

/** What is on screen, so that the phone's back button works. */
function useRoute(): [View, (view: View) => void] {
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

function Enroll({ hasTicket, problem, isBusy }: { hasTicket: boolean; problem: string | null; isBusy: boolean }) {
  const shell = useShell();
  const own = useView(({ name }) => name);
  const [text, setText] = useState("");
  const [name, setName] = useState(own);
  const ticket = text.trim() || shell.text;
  const trouble = (ticket && shell.ticketProblem(ticket)) || problem;
  return (
    <main className="gate">
      <h1>ukai</h1>
      <p>Make this phone one of your devices, and use the threads of all your machines from here.</p>
      {!hasTicket && (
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
      <button type="button" className="good" disabled={!ticket || isBusy} onClick={() => shell.enroll(text, name)}>
        {isBusy ? "Connecting…" : "Connect"}
      </button>
      <p className="dim">Whoever has this phone can run commands on your machines. If you lose it, revoke it.</p>
    </main>
  );
}

function Gate() {
  const shell = useShell();
  const contact = useView(({ contact }) => contact);
  const isOut = typeof contact === "object" && "out" in contact;
  const reason = typeof contact === "object" && "refused" in contact ? contact.refused.reason : undefined;
  if (contact === "connecting") {
    return (
      <main className="gate">
        <h1>ukai</h1>
        <p>Connecting…</p>
      </main>
    );
  }
  if (!shell.isServed && !reason) {
    const { has_ticket, problem } = isOut ? contact.out : { has_ticket: true, problem: null };
    return <Enroll hasTicket={has_ticket} problem={problem} isBusy={!isOut} />;
  }
  return (
    <main className="gate">
      <h1>ukai</h1>
      {reason && <p role="alert">{reason}</p>}
      {shell.isServed ? (
        <p>
          This browser is not logged in. Run <code>makima ukai web</code> and open the address that it prints.
        </p>
      ) : (
        <button type="button" onClick={() => shell.act("forget")}>
          Start over with a new code
        </button>
      )}
    </main>
  );
}

function Contact() {
  const { isServed } = useShell();
  const contact = useView(({ contact }) => contact);
  const lost = typeof contact === "object" && "lost" in contact ? contact.lost : undefined;
  if (!lost) return null;
  return (
    <p className="trouble" role="alert">
      No connection to your {isServed ? "daemon" : "machines"}
      <Passed since={lost.since} />: {lost.reason}. Trying again.
    </p>
  );
}

function Notice({ notice, open }: { notice: Told; open: ((thread: string) => void) | undefined }) {
  const { store } = useShell();
  const { id, text, is_error, is_kept, thread } = notice;
  useEffect(() => {
    if (is_kept) return;
    const timer = setTimeout(() => store.hush(id), is_error ? ERROR_MS : NOTICE_MS);
    return () => clearTimeout(timer);
  }, [store, id, is_error, is_kept]);
  return (
    <div className={is_error ? "said bad" : "said"} role={is_error ? "alert" : "status"}>
      <span className="pre">{text}</span>
      {thread && open && (
        <button type="button" onClick={() => open(thread)}>
          Open
        </button>
      )}
      <button type="button" className="quiet" aria-label="Dismiss" onClick={() => store.hush(id)}>
        ✕
      </button>
    </div>
  );
}

/** Tells the core whenever the user or the network is back, and when the page goes. */
function useAwake(shell: Shell): void {
  useEffect(() => {
    const wake = () => {
      if (document.visibilityState === "visible") shell.wake();
    };
    const hear = (event: StorageEvent) => shell.hear(event);
    // What was typed last is saved with it.
    const sleep = () => shell.give("asleep");
    shell.wake();
    addEventListener("storage", hear);
    document.addEventListener("visibilitychange", wake);
    addEventListener("online", wake);
    addEventListener("pageshow", wake);
    addEventListener("pagehide", sleep);
    return () => {
      removeEventListener("storage", hear);
      document.removeEventListener("visibilitychange", wake);
      removeEventListener("online", wake);
      removeEventListener("pageshow", wake);
      removeEventListener("pagehide", sleep);
    };
  }, [shell]);
}

function App() {
  const shell = useShell();
  const nameOf = useNames();
  const [view, go] = useRoute();
  const [asks, setAsks] = useState<Question[]>([]);
  // One that comes late waits behind the one that the user is looking at.
  const setAsk = useCallback((ask: Question) => setAsks((asks) => [...asks, ask]), []);
  const [ask] = asks;
  const [copying, setCopying] = useState<Project>();
  const { open } = view;
  const shownThread = open && "thread" in open ? open.thread : undefined;
  const isKnown = useView(({ has_lists, contact }) => has_lists || (typeof contact === "object" && "lost" in contact));
  const warning = useView(({ warning }) => warning);
  const machines = useView(({ machines }) => machines);
  const notices = useView(({ notices }) => notices);
  const place = useView(({ go }) => go);
  const project = useView(({ threads }) => threads.find(({ id }) => id === shownThread)?.project ?? null);
  useAwake(shell);
  useEffect(() => {
    if (!place) return;
    shell.store.went();
    go({ tab: "threads", open: place === "new_thread" ? { new: project } : place.thread });
  }, [place]);

  const show = (id: string) => go({ tab: "threads", open: { thread: id } });
  const shownNotices = (
    <div className="notices">
      {notices.map((notice) => (
        <Notice key={notice.id} notice={notice} open={notice.thread === shownThread ? undefined : show} />
      ))}
    </div>
  );
  if (!isKnown) {
    return (
      <>
        <Gate />
        {shownNotices}
      </>
    );
  }
  const list = () => go({ tab: view.tab });
  const copyTo = async ({ id, name }: Project, to: string) => {
    try {
      const plan = await shell.ask("_ukai/transfer/plan", { project: id, to, from: null });
      setAsk({
        title: `Copy ${name} to ${nameOf(to)}?`,
        text: [
          `${plan.files} files, ${size(plan.bytes)}, from ${nameOf(plan.from)} to ${plan.path}`,
          ...plan.warnings,
          plan.confirm ?? "",
        ].filter(Boolean),
        yes: "Copy",
        then: () => void shell.do("_ukai/transfer/start", { project: id, to, from: plan.from }),
      });
    } catch (error) {
      shell.complain(error);
    }
  };
  const hasIt = ({ machine, copies }: Project, id: string) => machine === id || copies.some((copy) => copy.machine === id);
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
          {warning && <p className="warning">{warning}</p>}
          <div className="scroll">
            {view.tab === "threads" && <Threads open={show} shown={shownThread} ask={setAsk} />}
            {view.tab === "projects" && (
              <Projects
                ask={setAsk}
                copyTo={setCopying}
                start={(project) => go({ tab: "projects", open: { new: project } })}
              />
            )}
            {view.tab === "machines" && <Machines ask={setAsk} />}
          </div>
        </nav>
        <main className="main">
          {open && "new" in open && <New project={open.new} back={list} />}
          {shownThread !== undefined && <ThreadView key={shownThread} id={shownThread} back={list} ask={setAsk} />}
          {!open && <p className="empty">Open a thread, or start a new one.</p>}
        </main>
      </div>
      {shownNotices}
      {copying && (
        <Pick
          title={`Copy ${copying.name} to`}
          options={machines
            .filter(({ id, is_online, is_client }) => is_online && !is_client && !hasIt(copying, id))
            .map(({ id, name }) => ({ key: id, label: name }))}
          pick={(to) => {
            setCopying(undefined);
            void copyTo(copying, to);
          }}
          close={() => setCopying(undefined)}
        />
      )}
      <Revoking />
      {ask && <Confirm key={ask.title} ask={ask} close={() => setAsks((asks) => asks.slice(1))} />}
    </>
  );
}

/** Keeps a core running. What the user would miss of one that ended is stored. */
function Page() {
  const [shell, setShell] = useState<Shell>();
  const [problem, setProblem] = useState<string>();
  useEffect(() => {
    const begin = async (program: Program, text: string) => {
      const again = (reason: string) => {
        console.error(`the core ended: ${reason}`);
        setTimeout(() => void begin(program, "").catch(fail), AGAIN_MS);
      };
      setShell(await Shell.start(program, text, again));
    };
    const fail = (error: unknown) => setProblem(textOf(error));
    loadProgram()
      .then((program) => begin(program, behind))
      .catch(fail);
  }, []);
  if (problem !== undefined) {
    return (
      <main className="gate">
        <h1>ukai</h1>
        <p role="alert">The page cannot start: {problem}</p>
      </main>
    );
  }
  return shell && (
    <ShellContext value={shell}>
      <App />
    </ShellContext>
  );
}

const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <Page />
    </StrictMode>,
  );
}
