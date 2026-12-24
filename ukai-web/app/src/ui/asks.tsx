// What an agent asks. Every client of the thread shows it, and the first answer counts.

import { useState } from "react";
import type { PermissionAnswer, PermissionOptionKind } from "../generated/makima.ts";
import type { Ask, Thread } from "../thread.ts";
import { questionsOf } from "../question.ts";
import { Markdown } from "./text.tsx";

const ANSWERS: [string, PermissionOptionKind, PermissionAnswer, string][] = [
  ["Allow", "allow_once", { type: "allow_once" }, "good"],
  ["For this thread", "allow_always", { type: "allow_session" }, ""],
  ["Always in this project", "allow_always", { type: "allow_always_project" }, ""],
  ["Always", "allow_always", { type: "allow_always_global" }, ""],
  ["Deny", "reject_once", { type: "deny" }, "bad"],
];

function Permission({ thread, ask }: { thread: Thread; ask: Extract<Ask, { kind: "permission" }> }) {
  const { tool, scopes } = ask.params._meta;
  const [guidance, setGuidance] = useState("");
  const give = (option: PermissionOptionKind, answer: PermissionAnswer) =>
    thread.answer(ask, {
      outcome: { outcome: "selected", optionId: option },
      _meta: { answer },
    });
  return (
    <>
      <p>
        <strong>{tool}</strong> wants to run{ask.from ? ` for ${ask.from}` : ""}:
      </p>
      <pre className="scopes">{scopes.length ? scopes.join("\n") : ask.params.toolCall.title}</pre>
      <div className="choices">
        {ANSWERS.map(([label, option, answer, look]) => (
          <button key={label} type="button" className={look} onClick={() => give(option, answer)}>
            {label}
          </button>
        ))}
      </div>
      <form
        className="line"
        onSubmit={(event) => {
          event.preventDefault();
          if (guidance.trim()) give("reject_once", { type: "deny_with_guidance", guidance });
        }}
      >
        <input
          value={guidance}
          placeholder="Or deny, and say what to do instead"
          aria-label="Deny and say what to do instead"
          onChange={(event) => setGuidance(event.target.value)}
        />
        <button type="submit" disabled={!guidance.trim()}>
          Send
        </button>
      </form>
    </>
  );
}

function Questions({ thread, ask }: { thread: Thread; ask: Extract<Ask, { kind: "question" }> }) {
  const questions = questionsOf(ask.params.questions);
  const [chosen, setChosen] = useState<string[][]>(() => questions.map(() => []));
  const [own, setOwn] = useState<string[]>(() => questions.map(() => ""));
  const answers = questions.map((_, index) => {
    const text = own[index]?.trim();
    return [...(chosen[index] ?? []), ...(text ? [text] : [])];
  });
  const send = (given: string[][]) => thread.answer(ask, { answer: { answers: given } });
  const choose = (index: number, label: string, many: boolean) => {
    const before = chosen[index] ?? [];
    const now = before.includes(label) ? before.filter((other) => other !== label) : [...before, label];
    const next = chosen.with(index, many ? now : [label]);
    setChosen(next);
    // One question with one answer needs no second tap.
    if (!many && questions.length === 1) send([[label]]);
  };
  return (
    <>
      {!questions.length && <p>This question cannot be shown.</p>}
      {questions.map((question, index) => {
        const { many } = question;
        return (
          <fieldset key={index}>
            <legend>
              <Markdown text={question.question} />
            </legend>
            <div className="options">
              {question.options.map(({ label, description }) => {
                const on = chosen[index]?.includes(label) ?? false;
                return (
                  <button
                    key={label}
                    type="button"
                    role={many ? "checkbox" : "radio"}
                    aria-checked={on}
                    className={on ? "option at" : "option"}
                    onClick={() => choose(index, label, many)}
                  >
                    <span>
                      {many ? (on ? "☑ " : "☐ ") : on ? "● " : "○ "}
                      {label}
                    </span>
                    {description && <span className="dim">{description}</span>}
                  </button>
                );
              })}
            </div>
            <input
              value={own[index]}
              placeholder="Your own answer"
              aria-label="Your own answer"
              onChange={(event) => {
                setOwn(own.with(index, event.target.value));
                if (!many && event.target.value) setChosen(chosen.with(index, []));
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter" && answers.every((given) => given.length)) send(answers);
              }}
            />
          </fieldset>
        );
      })}
      <div className="choices">
        <button
          type="button"
          className="good"
          disabled={!answers.length || !answers.every((given) => given.length)}
          onClick={() => send(answers)}
        >
          Answer
        </button>
        <button type="button" onClick={() => thread.answer(ask, { answer: { dismissed: true } })}>
          Dismiss
        </button>
      </div>
    </>
  );
}

/** The agent waits until the user has logged in, which this page cannot see. */
function Login({ thread, ask }: { thread: Thread; ask: Extract<Ask, { kind: "login" }> }) {
  return (
    <>
      <p>
        The provider refused the login of {thread.daemon.machine(thread.info?.machine ?? "")}. Log in
        again on that machine, with <code>makima auth login</code>. Then try again here.
      </p>
      <div className="choices">
        <button type="button" className="good" onClick={() => thread.answer(ask, null)}>
          Try again
        </button>
        <button type="button" onClick={() => thread.cancel()}>
          Stop
        </button>
      </div>
    </>
  );
}

export function Asks({ thread }: { thread: Thread }) {
  const [ask] = thread.asks;
  if (!ask) {
    return thread.answered ? (
      <p className="answered" role="status">
        {thread.answered}
      </p>
    ) : null;
  }
  const more = thread.asks.length - 1;
  const titles = { permission: "Permission", question: "Question", login: "Login needed" };
  return (
    <section className="ask" aria-label={titles[ask.kind]} key={ask.key}>
      <h3>
        {titles[ask.kind]}
        {ask.kind !== "permission" && ask.from && ` from ${ask.from}`}
        {more > 0 && <span className="dim"> and {more} more</span>}
      </h3>
      {ask.kind === "permission" && <Permission thread={thread} ask={ask} />}
      {ask.kind === "question" && <Questions thread={thread} ask={ask} />}
      {ask.kind === "login" && <Login thread={thread} ask={ask} />}
    </section>
  );
}
