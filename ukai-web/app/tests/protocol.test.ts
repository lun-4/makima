// Runs with `node --test`, which needs nothing installed. What needs a page is tested in a browser,
// in tests/daemon_workers/web.rs.

import assert from "node:assert/strict";
import { test } from "node:test";
import { updated } from "../src/buffer.ts";
import { Cursor, Journal, type JournalRecord, type StoredMessage } from "../src/journal.ts";
import { Draft, type Picture } from "../src/draft.ts";
import { enrollingKey, merged, readTicket } from "../src/phone.ts";
import { Lines, chunks } from "../src/wire.ts";

const ROOT = "root";
const user = (text: string): StoredMessage => ({ role: "user", content: [{ type: "text", text }] });
const model = (text: string): StoredMessage => ({ role: "assistant", content: [{ type: "text", text }] });
const said = (id: string, d: StoredMessage): JournalRecord => ({ t: "msg", id, agent: ROOT, d });
const texts = (journal: Journal) =>
  journal.items(ROOT).map((item) => ("text" in item ? item.text : item.kind));

test("lines come together from any pieces, also within a letter", () => {
  const bytes = new TextEncoder().encode('{"a":"é🦀"}\nsecond\nrest');
  for (const size of [1, 2, 3, 7, 100]) {
    const lines = new Lines();
    const found = chunks(bytes, size).flatMap((chunk) => lines.push(chunk));
    assert.deepEqual(found, ['{"a":"é🦀"}', "second"]);
    assert.deepEqual(lines.push(new TextEncoder().encode("!\n")), ["rest!"]);
  }
});

test("a fork goes back, and what came after its target is gone", () => {
  const journal = new Journal();
  for (const record of [said("1", user("one")), said("2", model("two")), said("3", user("three"))]) {
    journal.apply(record);
  }
  assert.deepEqual(texts(journal), ["one", "two", "three"]);
  journal.apply({ t: "fork", agent: ROOT, target: "2", note_id: "n", note: "" });
  journal.apply(said("4", user("other")));
  assert.deepEqual(texts(journal), ["one", "two", "other"]);
});

test("a compaction keeps what was said, and a fork may go back to what it kept", () => {
  const journal = new Journal();
  journal.apply(said("1", user("one")));
  journal.apply({ t: "compaction", agent: ROOT, messages: [user("summary")], ids: ["s"] });
  journal.apply(said("2", user("two")));
  const [first, note, last] = texts(journal);
  assert.deepEqual([first, last], ["one", "two"]);
  assert.match(note ?? "", /summarized/);
  journal.apply({ t: "fork", agent: ROOT, target: "s", note_id: "n", note: "" });
  assert.equal(texts(journal).length, 2);
});

test("a plugin reads what the model gets, and what was spent", () => {
  const journal = new Journal();
  const read = (most?: number) =>
    journal.messages(journal.root, most).map(({ content }) => (content?.[0] as { text: string }).text);
  journal.apply(said("1", user("one")));
  journal.apply(said("2", model("two")));
  assert.deepEqual(read(), ["one", "two"]);
  assert.deepEqual(read(1), ["two"]);
  const messages = [user("summary"), model("kept")];
  journal.apply({ t: "compaction", agent: ROOT, messages, ids: ["s", "k"] });
  journal.apply(said("3", user("three")));
  assert.deepEqual(read(), ["summary", "kept", "three"]);
  journal.apply({ t: "fork", agent: ROOT, target: "s", note_id: "n", note: "went back" });
  assert.deepEqual(read(), ["summary", "went back"]);
  journal.apply({ t: "fork", agent: ROOT, target: "2", note_id: "m", note: "further" });
  assert.deepEqual(read(), ["one", "two", "further"]);

  const small = { provider: "p", id: "small", input: 1, cost: 0.5 };
  const large = { provider: "p", id: "large", input: 9, cost: 1 };
  journal.apply({ t: "usage", token_usage: { input: 10 }, usage_by_model: [small, large] });
  const { total, models } = journal.usage();
  assert.deepEqual([total.input, total.output, total.cost], [10, 0, 1.5]);
  assert.deepEqual(models, [large, small]);
});

test("only what a user would see is shown", () => {
  const journal = new Journal();
  journal.apply(said("1", { ...user("for the model"), display_text: "typed" }));
  journal.apply(said("2", { ...user("hidden"), display_text: "" }));
  journal.apply(said("3", { ...user("noticed"), kind: "observation" }));
  assert.deepEqual(texts(journal), ["typed"]);
});

test("a replay goes on only after what is saved", () => {
  const cursor = new Cursor();
  cursor.started(undefined);
  cursor.received(0, false);
  assert.equal(cursor.after(), undefined, "in the middle of the first replay");
  cursor.received(1, false);
  cursor.caughtUp(3, 2);
  assert.equal(cursor.after(), 1);
  cursor.received(undefined, true);
  assert.equal(cursor.after(), undefined, "nothing says that this one is saved");
  cursor.saved(2);
  assert.equal(cursor.after(), 2);
});

test("a diff that does not fit asks for a snapshot", () => {
  const line = (text: string) => ({ spans: [{ text }] });
  const before = { version: 1, lines: ["a", "b", "c"].map(line) };
  const splices = [
    { start: 0, delete: 1, insert: [line("A")] },
    { start: 2, delete: 1, insert: [line("x"), line("y")] },
  ];
  const after = updated(before, { type: "diff", base: 1, version: 2, splices });
  assert.deepEqual(after?.lines.map((one) => one.spans[0]?.text), ["A", "b", "x", "y"]);
  assert.equal(updated(before, { type: "diff", base: 7, version: 8, splices }), undefined);
  const outside = [{ start: 3, delete: 1, insert: [] }];
  assert.equal(updated(before, { type: "diff", base: 1, version: 2, splices: outside }), undefined);
});

test("a ticket is read from an address or alone, and nothing else is one", () => {
  const ticket = `phone1${"a".repeat(64)}${"b".repeat(32)}https://relay.example/`;
  const found = { node: "a".repeat(64), secret: "b".repeat(32), relay: "https://relay.example/" };
  assert.deepEqual(readTicket(ticket), found);
  assert.deepEqual(readTicket(`https://page.example/#${ticket}`), found);
  assert.equal(readTicket("phone1xyz"), undefined);
  assert.equal(readTicket(ticket.replace("https:", "javascript:")), undefined);
});

test("the newest entry of an author about something is kept", () => {
  const entry = (author: string, wall_ms: number, name: string) => ({
    payload: JSON.stringify({ key: { kind: "node", node: "n" }, author, stamp: { wall_ms, counter: 0 }, name }),
    signature: "",
  });
  const first = merged({}, [entry("a", 2, "new"), entry("a", 1, "old"), entry("b", 1, "other")]);
  const names = Object.values(first).map(({ payload }) => JSON.parse(payload).name);
  assert.deepEqual(names.sort(), ["new", "other"]);
});

test("a message keeps the setup of its turn, also when the agent changes later", () => {
  const journal = new Journal();
  const state = (generation: number, change: object): JournalRecord =>
    ({ t: "state", d: { agent: ROOT, generation, change } }) as JournalRecord;
  const config = (id: string) => ({ kind: "config", model: { provider: "p", id }, fast: false, mode: { id: "build" } });
  const turn = (name: string, generation: number) => [
    state(generation, { kind: "admitted", turn: name }),
    state(generation, { kind: "turn_input", turn: name, input: null }),
  ];
  const records = [state(1, config("one")), ...turn("a", 1), said("1", model("first")), state(2, config("two"))];
  for (const record of [...records, said("2", model("still first")), ...turn("b", 2), said("3", model("second"))]) {
    journal.apply(record);
  }
  const writers = journal
    .items(ROOT)
    .map((item) => item.kind === "agent" && journal.config(ROOT, item.generation ?? 0)?.model.id);
  assert.deepEqual(writers, ["one", "one", "two"]);
});

/** An image that is read once the test says so. */
function slowly(name: string): { file: File; read(): void; fail(): void } {
  const file = new File(["x"], name, { type: "image/png" });
  let read = (_: ArrayBuffer) => {};
  let fail = (_: Error) => {};
  const bytes = new Promise<ArrayBuffer>((done, failed) => {
    read = done;
    fail = failed;
  });
  file.arrayBuffer = () => bytes;
  return { file, read: () => read(new ArrayBuffer(1)), fail: () => fail(new Error("gone")) };
}

function writing(isConnected = true) {
  const sent: [string, string[]][] = [];
  const said: string[] = [];
  const draft = new Draft({
    say: (text) => said.push(text),
    changed: () => {},
    send: (text: string, pictures: Picture[]) => {
      if (isConnected) sent.push([text, pictures.map(({ name }) => name)]);
      return isConnected;
    },
  });
  return { draft, sent, said };
}

test("a message waits for the images that are still being read", async () => {
  const { draft, sent } = writing();
  const [one, two] = [slowly("one"), slowly("two")];
  const added = draft.add([one.file, two.file]);
  draft.send("look");
  draft.send("look");
  one.read();
  await new Promise(setImmediate);
  assert.deepEqual([sent, draft.held, draft.reading], [[], "look", 1]);
  two.read();
  await added;
  assert.deepEqual(sent, [["look", ["one", "two"]]]);
  assert.deepEqual([draft.held, draft.pictures, draft.sent], [undefined, [], 1]);
});

test("an image alone is a message too", async () => {
  const { draft, sent } = writing();
  const one = slowly("one");
  const added = draft.add([one.file]);
  draft.send("");
  one.read();
  await added;
  assert.deepEqual(sent, [["", ["one"]]]);
});

test("a message does not go out without an image that cannot be read", async () => {
  for (const left of [false, true]) {
    const { draft, sent, said } = writing();
    const [bad, good] = [slowly("bad"), slowly("good")];
    const added = draft.add([bad.file, good.file]);
    draft.send("look");
    draft.left = left;
    bad.fail();
    good.read();
    await added;
    assert.deepEqual([sent, draft.sent, draft.held], [[], 0, undefined]);
    assert.deepEqual(draft.pictures.map(({ name }) => name), ["good"]);
    assert.match(said[0] ?? "", /bad cannot be read: gone. The message was not sent/);
    // Nobody could copy it out of a field that is gone.
    assert.equal(said[0]?.includes("look"), left);
  }
});

test("a message that cannot go out any more stays", async () => {
  const { draft, said } = writing(false);
  const one = slowly("one");
  const added = draft.add([one.file]);
  draft.send("look");
  one.read();
  await added;
  assert.deepEqual([draft.sent, draft.held, draft.pictures.length], [0, undefined, 1]);
  assert.match(said[0] ?? "", /not connected/);
});

test("a ticket is used with one key until it worked", () => {
  const kept = new Map<string, string>();
  const localStorage = {
    getItem: (key: string) => kept.get(key) ?? null,
    setItem: (key: string, value: string) => void kept.set(key, value),
  };
  Object.assign(globalThis, { localStorage });
  const key = enrollingKey("a");
  assert.match(key, /^[0-9a-f]{64}$/);
  assert.equal(enrollingKey("a"), key);
  assert.notEqual(enrollingKey("b"), key);
});
