// What an agent asks. Every client of the thread shows it, and the first answer counts.

import { useState } from "react";
import type { Ask, PermissionChoice } from "../generated/core.ts";
import { isKey } from "./parts.tsx";
import { Markdown } from "./text.tsx";
import type { Here } from "./thread.tsx";

type Of<Kind extends string> = Extract<Ask, Record<Kind, unknown>>[Kind];

const CHOICES: Record<Extract<PermissionChoice, string>, [label: string, look: string]> = {
  allow_once: ["Allow", "good"],
  allow_session: ["For this thread", ""],
  allow_project: ["Always in this project", ""],
  allow_always: ["Always", ""],
  deny: ["Deny", "bad"],
  deny_project: ["Never in this project", ""],
  deny_always: ["Never", ""],
};

function Permission({ here, ask }: { here: Here; ask: Of<"permission"> }) {
  const { id, from, tool, scopes, choices } = ask;
  const [guidance, setGuidance] = useState("");
  const give = (choice: PermissionChoice) => here.tell({ permit: { ask: id, choice } });
  return (
    <>
      <p>
        <strong>{tool}</strong> wants to run{from ? ` for ${from}` : ""}:
      </p>
      <div className="scopes">
        {scopes.map((scope, index) => (
          <pre key={index}>
            {scope.split("\n").map((line, at) => (
              <div key={at}>{line || " "}</div>
            ))}
          </pre>
        ))}
      </div>
      <div className="choices">
        {choices.map((choice) => {
          if (typeof choice !== "string") return null;
          const [label, look] = CHOICES[choice];
          return (
            <button key={choice} type="button" className={look} onClick={() => give(choice)}>
              {label}
            </button>
          );
        })}
      </div>
      <form
        className="line"
        onSubmit={(event) => {
          event.preventDefault();
          if (guidance.trim()) give({ deny_with_guidance: { guidance } });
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

function Questions({ here, ask: { id, questions } }: { here: Here; ask: Of<"question"> }) {
  const [chosen, setChosen] = useState<string[][]>(() => questions.map(() => []));
  const [own, setOwn] = useState<string[]>(() => questions.map(() => ""));
  const answers = questions.map((_, index) => {
    const text = own[index]?.trim();
    return [...(chosen[index] ?? []), ...(text ? [text] : [])];
  });
  const [feedback, setFeedback] = useState("");
  // As on the Review tab of makima: only where the answers are looked over before they are sent.
  const hasReview = questions.length > 1 || (questions[0]?.takes_many ?? false);
  const send = (answers: string[][] | null) =>
    here.tell({ answer: { ask: id, answers, feedback: hasReview ? feedback : null } });
  const choose = (index: number, label: string, many: boolean) => {
    const before = chosen[index] ?? [];
    const now = before.includes(label) ? before.filter((other) => other !== label) : [...before, label];
    const next = chosen.with(index, many ? now : [label]);
    setChosen(next);
    if (!many) setOwn(own.with(index, ""));
    // One question with one answer needs no second tap.
    if (!many && questions.length === 1) send([[label]]);
  };
  return (
    <>
      {!questions.length && <p>This question cannot be shown.</p>}
      {questions.map((question, index) => {
        const { takes_many: many } = question;
        return (
          <fieldset key={index}>
            <legend>
              <Markdown text={question.text} />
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
                if (isKey(event, "Enter") && answers.every((given) => given.length)) send(answers);
              }}
            />
          </fieldset>
        );
      })}
      {hasReview && (
        <textarea
          value={feedback}
          placeholder="Feedback for the model (optional)"
          aria-label="Feedback for the model"
          onChange={(event) => setFeedback(event.target.value)}
        />
      )}
      <div className="choices">
        <button
          type="button"
          className="good"
          disabled={!answers.length || !answers.every((given) => given.length)}
          onClick={() => send(answers)}
        >
          Answer
        </button>
        <button type="button" onClick={() => send(null)}>
          Dismiss
        </button>
      </div>
    </>
  );
}

/** Something that this page cannot see. */
function Elsewhere({ here, ask: { id, text } }: { here: Here; ask: Of<"other"> }) {
  return (
    <>
      <p>{text}</p>
      <div className="choices">
        <button type="button" className="good" onClick={() => here.tell({ done: { ask: id } })}>
          Try again
        </button>
        <button type="button" onClick={() => here.tell({ stop_asker: { ask: id } })}>
          Stop
        </button>
      </div>
    </>
  );
}

function Head({ title, from, more }: { title: string; from?: string | null; more: number }) {
  return (
    <h3>
      {title}
      {from && ` from ${from}`}
      {more > 0 && <span className="dim"> and {more} more</span>}
    </h3>
  );
}

export function Asks({ here }: { here: Here }) {
  const { asks, answers } = here.thread;
  const [ask] = asks;
  if (!ask) return null;
  const more = asks.length - 1;
  // Its buttons came up under the mouse, or beside a message that is still being written.
  const isEarly = answers !== "taken";
  if ("permission" in ask) {
    return (
      <section className="ask" aria-label="Permission" key={ask.permission.id}>
        <Head title="Permission" more={more} />
        <fieldset disabled={isEarly}>
          <Permission here={here} ask={ask.permission} />
        </fieldset>
      </section>
    );
  }
  if ("question" in ask) {
    return (
      <section className="ask" aria-label="Question" key={ask.question.id}>
        <Head title="Question" from={ask.question.from} more={more} />
        <fieldset disabled={isEarly}>
          <Questions here={here} ask={ask.question} />
        </fieldset>
      </section>
    );
  }
  return (
    <section className="ask" aria-label="Needs you" key={ask.other.id}>
      <Head title="Needs you" from={ask.other.from} more={more} />
      <fieldset disabled={isEarly}>
        <Elsewhere here={here} ask={ask.other} />
      </fieldset>
    </section>
  );
}
