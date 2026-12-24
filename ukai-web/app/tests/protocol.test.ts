// Runs with `node --test`, which needs nothing installed. What needs a page is tested in a browser,
// in tests/daemon_workers/web.rs.

import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { test } from "node:test";
import { updated } from "../src/buffer.ts";
import { Cursor, Journal, type JournalRecord, type StoredMessage } from "../src/journal.ts";
import { Daemon } from "../src/daemon.ts";
import { Draft, type Picture } from "../src/draft.ts";
import { fileIn, fileMention, mentionIn } from "../src/mentions.ts";
import { Phone, enrollingKey, merged, readTicket } from "../src/phone.ts";
import { questionsOf } from "../src/question.ts";
import { isListed, label, waits } from "../src/queue.ts";
import { Fates } from "../src/revocation.ts";
import { type Peer, RpcError } from "../src/rpc.ts";
import { Thread } from "../src/thread.ts";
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
  journal.apply({ t: "usage", token_usage: { input_tokens: 10 }, usage_by_model: [small, large] });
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
  const relay = "https://relay.example/";
  const nowhere = `ukai1${"a".repeat(64)}${"b".repeat(32)}`;
  const direct = "192.168.1.2:4000,2001:db8::1:4000";
  const ticket = `${nowhere}${relay},${direct}`;
  const found = { node: "a".repeat(64), secret: "b".repeat(32), relay };
  for (const text of [ticket, `https://ukai1.example/#${ticket}`, `makima daemon enroll ${ticket}\n`]) {
    assert.deepEqual(readTicket(text), found);
  }
  for (const text of [nowhere, nowhere + direct, ticket.replace("https:", "javascript:")]) {
    assert.deepEqual(readTicket(text), { ...found, relay: undefined });
  }
  for (const text of ["", "ukai1xyz", ticket.replace("ukai1", "phone1"), nowhere.slice(0, -1)]) {
    assert.equal(readTicket(text), undefined);
  }
});

test("the newest entry of an author about something is kept", () => {
  const entry = (author: string, wall_ms: number, name: string) => ({
    payload: JSON.stringify({ key: { kind: "node", node: "n" }, author, stamp: { wall_ms, counter: 0 }, name }),
    signature: "",
  });
  const first = merged({}, [entry("a", 2, "new"), entry("a", 1, "old"), entry("b", 1, "other")]);
  const names = Object.values(first).map(({ payload }) => JSON.parse(payload).name);
  assert.deepEqual(names.sort(), ["new", "other"]);
  // Of two that are as new, every machine and phone keeps the same one.
  const [one, two] = [entry("a", 3, "one"), entry("a", 3, "two")];
  for (const news of [[one, two], [two, one]]) assert.deepEqual(Object.values(merged({}, news)), [two]);
});

test("a mention starts a word, as for the daemon", () => {
  assert.equal(mentionIn("fix @node:desk it"), "@node:desk ");
  assert.equal(mentionIn('@project:"my app" x'), '@project:"my app" ');
  assert.equal(mentionIn("mail me@node:desk now"), undefined);
  assert.equal(mentionIn("still typing @node:desk"), undefined);
});

test("a file is named as the worker reads it", () => {
  const names: [path: string, mention: string][] = [
    ["src/main.rs", "@src/main.rs"],
    ["docs/release notes.md", '@"docs/release notes.md"'],
    ["file?", '@"file?"'],
    ['say "hi" now', `@'say "hi" now'`],
    ["it's \"a\\b\" c", '@"it\'s \\"a\\\\b\\" c"'],
  ];
  for (const [path, mention] of names) {
    assert.equal(fileMention(path, false), mention);
    // Whoever goes on typing within the quotes looks for the same path.
    const open = fileMention(path, true);
    assert.deepEqual(fileIn(`see ${open}`), { path, at: 4 });
  }
  assert.equal(fileMention("my dir/", true), '@"my dir/');
  assert.deepEqual(fileIn('@"my dir/no'), { path: "my dir/no", at: 0 });
  assert.deepEqual(fileIn("@"), { path: "", at: 0 });
  for (const text of ['@"my dir/" ', '@"my dir/"', "@src x", "mail me@src", '@"my\nword']) assert.equal(fileIn(text), undefined, text);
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
    agent: () => undefined,
    send: (text: string, pictures: Picture[]) => {
      if (isConnected) sent.push([text, pictures.map(({ name }) => name)]);
      return isConnected ? undefined : "not connected";
    },
  });
  return { draft, sent, said };
}

test("what waits says when it goes in, as in makima-protocol", () => {
  const message = { id: { submission: 1 }, type: "message", turn_id: "t", text: "hi" } as const;
  const compact = { id: { operation: 1 }, type: "compact", instructions: "short" } as const;
  assert.deepEqual([label(message), label(compact)], ["hi", "/compact short"]);
  assert.deepEqual([isListed(message), isListed({ ...message, already_displayed: true })], [true, false]);
  assert.equal(waits(message, {}), undefined);
  assert.match(waits({ ...message, goes_in: "next_step" }, { held: true }) ?? "", /next step/);
  assert.match(waits({ ...message, goes_in: "after_turn" }, {}) ?? "", /after this turn/);
  assert.match(waits({ ...message, goes_in: "after_turn" }, { held: true }) ?? "", /next message/);
});

test("a message that is taken back is in the field with its images", () => {
  const { draft } = writing();
  draft.takeBack("look", [
    { type: "text", text: "look" },
    { type: "image", data: "aW1n", mimeType: "image/png" },
  ]);
  assert.equal(draft.text, "look");
  assert.deepEqual(draft.pictures.map(({ type, data }) => [type, data]), [["image/png", "aW1n"]]);
});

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

test("an image that comes after a message was sent is no part of it", async () => {
  const { draft, sent, said } = writing();
  const one = slowly("one");
  const added = draft.add([one.file]);
  draft.send("look");
  const late = slowly("late");
  late.read();
  await draft.add([late.file]);
  one.read();
  await added;
  assert.deepEqual([sent, draft.pictures, draft.reading], [[["look", ["one"]]], [], 0]);
  assert.match(said[0] ?? "", /still waits for its images/);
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

test("an image that is too large beside the others is refused", async () => {
  const { draft, said } = writing();
  const large = { id: 0, name: "large", type: "image/png", url: "", data: "A".repeat(120 * 1024 * 1024 - 4) };
  draft.pictures = [large];
  const add = async (name: string) => {
    const { file, read } = slowly(name);
    read();
    await draft.add([file]);
    return draft.pictures.map(({ name }) => name);
  };
  // One byte is four letters of base64.
  assert.deepEqual(await add("fits"), ["large", "fits"]);
  assert.deepEqual(await add("more"), ["large", "fits"]);
  assert.deepEqual(said, ["more does not fit: the images are too large together"]);
  draft.remove(large);
  assert.deepEqual(await add("more"), ["fits", "more"]);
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

/** Gives the page a browser's storage with nothing in it. */
function forgetful(): void {
  const kept = new Map<string, string>();
  const localStorage = {
    getItem: (key: string) => kept.get(key) ?? null,
    setItem: (key: string, value: string) => void kept.set(key, value),
    removeItem: (key: string) => void kept.delete(key),
  };
  Object.assign(globalThis, { localStorage });
}

test("a ticket is used with one key until it worked", () => {
  forgetful();
  const key = enrollingKey("a");
  assert.match(key, /^[0-9a-f]{64}$/);
  assert.equal(enrollingKey("a"), key);
  assert.notEqual(enrollingKey("b"), key);
});

/** The network part, which fails to load once and then finds no machine. */
const NET = `
  let loads = 0;
  export default async () => {
    if (!loads++) throw new Error("the network part did not load");
  };
  export const Node = {
    start: async () => ({ connect: () => Promise.reject(new Error("the machine is off")) }),
  };
`;

test("the network part is loaded again after it failed to", async () => {
  const net = { url: `data:text/javascript,${encodeURIComponent(NET)}`, shortCircuit: true };
  const hooks = registerHooks({ resolve: (name, context, next) => (name === "./net.js" ? net : next(name, context)) });
  forgetful();
  const kept = { key: "00", relay: "https://relay.example/", machines: ["a"], directory: {} };
  localStorage.setItem("ukai.phone", JSON.stringify(kept));
  const phone = Phone.stored("phone") as Phone;
  const open = () => phone.open({ bytes: () => {}, closed: () => {} });
  try {
    await assert.rejects(open, /did not load/);
    await assert.rejects(open, /the machine is off/);
  } finally {
    hooks.deregister();
  }
});

test("what ended while the link was gone is not shown any more", async () => {
  const sockets: Socket[] = [];
  /** A daemon that knows nothing and answers everything. */
  class Socket {
    onopen = () => {};
    onclose = () => {};
    onmessage = (_: { data: ArrayBuffer }) => {};
    constructor() {
      sockets.push(this);
      queueMicrotask(() => this.onopen());
    }
    send(bytes: Uint8Array): void {
      const { id, method } = JSON.parse(new TextDecoder().decode(bytes));
      this.say({ id, result: method === "_ukai/hello" ? {} : [] });
    }
    say(message: object): void {
      const { buffer } = new TextEncoder().encode(`${JSON.stringify(message)}\n`);
      this.onmessage({ data: buffer as ArrayBuffer });
    }
    close(): void {
      this.onclose();
    }
  }
  Object.assign(globalThis, { WebSocket: Socket, location: { host: "localhost" } });
  forgetful();
  const daemon = new Daemon(false);
  const until = async (kind: string) => {
    while (daemon.contact.kind !== kind) await new Promise(setImmediate);
  };
  daemon.logIn(undefined);
  await until("up");
  const event = (params: object) => sockets.at(-1)?.say({ method: "_ukai/event", params });
  const state = { state: "copying", bytes: 37, total: 100 };
  event({ type: "transfer", id: "1", project: "p", machine: "m", state });
  event({ type: "restart_needed", message: "restart the daemon" });
  assert.deepEqual([daemon.copies.size, daemon.warning], [1, "restart the daemon"]);
  sockets.at(-1)?.close();
  await until("lost");
  daemon.nudge();
  await until("up");
  assert.deepEqual([daemon.copies.size, daemon.warning], [0, ""]);
  daemon.forget();
});

test("a machine that stays out stays out when the question comes back", async () => {
  const impact = (kept: string[]) =>
    Promise.resolve({ introduced: ["tablet"], revoked: kept.includes("tablet") ? [] : ["laptop", "camera"] });
  const fates = new Fates((id) => id);
  const on = (all: { key: string; on: boolean }[]) => all.flatMap((fate) => (fate.on ? [fate.key] : []));
  const first = on(await fates.next([], impact));
  assert.deepEqual(first, ["out laptop", "out camera"]);
  // The user lets the camera back in, and keeps the tablet for a moment.
  await fates.next(["out laptop"], (kept, declined) => {
    assert.deepEqual([kept, declined], [[], ["camera"]], "both answers change what happens");
    return impact(kept);
  });
  assert.deepEqual(on(await fates.next(["out laptop", "in tablet"], impact)), ["in tablet"]);
  const again = on(await fates.next([], impact));
  assert.deepEqual(again, ["out laptop"]);
  assert.deepEqual(fates.declined(again), ["camera"]);
  assert.deepEqual(fates.kept(again), []);
});

test("an answer that comes late decides nothing", async () => {
  const fates = new Fates((id) => id);
  await fates.next([], async () => ({ introduced: ["tablet"], revoked: [] }));
  let late = (_: { introduced: string[]; revoked: string[] }) => {};
  const slow = fates.next([], () => new Promise((done) => (late = done)));
  await fates.next(["in tablet"], async () => ({ introduced: ["tablet"], revoked: [] }));
  late({ introduced: ["tablet"], revoked: ["laptop"] });
  await slow;
  assert.deepEqual(fates.declined(["in tablet"]), []);
});

test("a question is read as the terminal client reads it", () => {
  const options = [{ label: "a", description: "first" }, { label: 1 }, "b", { label: "c", description: "" }];
  const [one, two] = questionsOf([{ question: "Q", multiple: true, options }, { multiSelect: false }]);
  assert.deepEqual(one, { question: "Q", many: true, options: [{ label: "a", description: "first" }, { label: "c" }] });
  assert.deepEqual(two, { question: "", many: false, options: [] });
  assert.deepEqual(questionsOf("what?"), []);
});

/** A thread whose worker does what the test says. */
function followed() {
  const said: string[] = [];
  const asked: { method: string; params: unknown; done(value: unknown): void; failed(error: Error): void }[] = [];
  let peer: Peer | undefined;
  let last = 0;
  const ask = (method: string, params: unknown) => {
    const answer = new Promise((done, failed) => asked.push({ method, params, done, failed }));
    return { id: ++last, answer };
  };
  const rpc = { ask, request: (method: string, params: unknown) => ask(method, params).answer, notify: () => {}, close: () => peer?.closed("left") };
  const daemon = {
    drafts: new Map<string, Draft>(),
    thread: () => ({ id: "t", machine: "m", online: true, folder_missing: false }),
    machine: () => "desk",
    say: (text: string) => said.push(text),
    connect: async (with_: Peer) => {
      peer = with_;
      return rpc;
    },
  };
  const follow = () => new Thread(daemon as never, { id: "t" } as never);
  const thread = follow();
  const next = async (method: string) => {
    for (;;) {
      const found = asked.find((one) => one.method === method);
      if (found) return found;
      await new Promise(setImmediate);
    }
  };
  const open = async () => {
    (await next("_ukai/thread/open")).done(null);
    (await next("_makima/subscribe")).done({ log_version: 1, next_ord: 0 });
    while (!thread.ready) await new Promise(setImmediate);
    peer?.notice("_makima/journal", { session_id: "t", record: { t: "agent", d: { id: ROOT } } });
  };
  const event = (event: object) => peer?.notice("_makima/session/event", { session_id: "t", event });
  return { thread, follow, said, asked, next, open, event, peer: () => peer };
}

test("a message is kept while the thread is being opened", async () => {
  const { thread, said, asked, next, open } = followed();
  await next("_ukai/thread/open");
  thread.draft.send("early");
  const prompts = () => asked.filter(({ method }) => method === "session/prompt").length;
  assert.deepEqual([thread.draft.sent, prompts()], [0, 0]);
  assert.match(said.join(), /still being opened/);
  await open();
  thread.draft.send("early");
  assert.deepEqual([thread.draft.sent, prompts()], [1, 1]);
  (await next("session/prompt")).failed(new RpcError(-1000, "no"));
  await new Promise(setImmediate);
  assert.match(said.at(-1) ?? "", /no. This was not sent:\nearly/);
  thread.leave();
});

test("a message that the worker refused gives its text back", async () => {
  const { thread, said, next, open, peer } = followed();
  await open();
  thread.draft.send("for nobody");
  const prompt = await next("session/prompt");
  peer()?.notice("_makima/session/admitted", {
    session_id: "t",
    request: 3,
    agent: "child",
    outcome: { refused: "the agent has ended" },
  });
  prompt.failed(new RpcError(-1000, "the agent has ended"));
  await new Promise(setImmediate);
  assert.deepEqual(said, ["the agent has ended. This was not sent:\nfor nobody"]);
  thread.leave();
});

test("a message is for the agent that the user wrote it to", async () => {
  const { thread, follow, asked, open } = followed();
  const agents = () => asked.flatMap(({ method, params }) =>
    method === "session/prompt" ? [(params as { _meta: { agent?: string } })._meta.agent] : [],
  );
  await open();
  thread.shown = "child";
  const one = slowly("one");
  const added = thread.draft.add([one.file]);
  thread.draft.send("look");
  thread.shown = undefined;
  one.read();
  await added;
  assert.deepEqual(agents(), ["child"]);

  thread.shown = "child";
  thread.draft.text = "not sent";
  thread.leave();
  const again = follow();
  assert.deepEqual([again.draft.text, again.shown], ["not sent", "child"]);
  again.draft.text = "";
  again.leave();
});

test("a folder is chosen so that what is in it can be chosen next", async () => {
  const { thread, next, open } = followed();
  await open();
  const shown: string[][] = [];
  const show = (choices: { insert: string }[]) => shown.push(choices.map(({ insert }) => insert));
  thread.complete("~/my", show);
  const candidates = [{ path: "~/my dir", directory: true }, { path: "~/my file", directory: false }];
  (await next("_makima/files/complete")).done({ candidates });
  await new Promise(setImmediate);
  thread.complete("my", show);
  (await next("_makima/files/list")).done({ paths: ["my dir/", "my.rs"], done: true });
  await new Promise(setImmediate);
  assert.deepEqual([shown[0], shown.at(-1)], [['@"~/my dir/', '@"~/my file"'], ["@my.rs", '@"my dir/']]);
  thread.leave();
});

test("a command that was refused gives its text back", async () => {
  const { thread, said, next, open, peer } = followed();
  await open();
  peer()?.notice("_makima/commands/list", { commands: [{ name: "/rename" }] });
  thread.draft.send("/rename a long name");
  (await next("_makima/commands/run")).failed(new RpcError(-1000, "no"));
  await new Promise(setImmediate);
  assert.match(said.at(-1) ?? "", /no. This was not sent:\n\/rename a long name/);
  thread.leave();
});

test("the link goes once the worker has a command, and not when that ends", async () => {
  const { thread, said, next, open, peer } = followed();
  let isClosed = false;
  await open();
  const { closed } = peer() as Peer;
  (peer() as Peer).closed = (reason) => {
    isClosed = true;
    closed(reason);
  };
  peer()?.notice("_makima/commands/list", { commands: [{ name: "/build" }] });
  thread.draft.send("/build all");
  const command = await next("_makima/commands/run");
  thread.leave();
  assert.equal(isClosed, false);
  (await next("_makima/session/sync")).done(null);
  await new Promise(setImmediate);
  assert.equal(isClosed, true);
  // The command went wrong while the user still looked.
  command.failed(new RpcError(-1000, "no compiler"));
  await new Promise(setImmediate);
  assert.deepEqual(said, ["no compiler:\n/build all"]);
});

test("what was not sent is there again when the thread is", async () => {
  const { thread, follow, said } = followed();
  const [seen, late] = [slowly("seen"), slowly("late")];
  thread.draft.text = "half a thought";
  const added = [thread.draft.add([seen.file]), thread.draft.add([late.file])];
  seen.read();
  await added[0];
  thread.leave();
  late.read();
  await added[1];
  const again = follow();
  assert.equal(again.draft.text, "half a thought");
  assert.deepEqual(again.draft.pictures.map(({ name }) => name), ["seen", "late"]);
  again.draft.desk.send = () => undefined;
  again.draft.send("half a thought");
  again.leave();
  const last = follow();
  assert.deepEqual([last.draft.text, last.draft.pictures, said], ["", [], []]);
  last.leave();
});

/** A thread whose worker opens files, all of them called notes.md. */
async function editing() {
  const all = followed();
  await all.open();
  const results: string[] = [];
  const opened = (edit: string, content: string, path?: string) =>
    all.peer()?.request(
      "_makima/ui/action",
      { type: "open_editor", edit, session_id: "t", file_name: "notes.md", content, ...(path && { path }) },
      { result: () => results.push(edit), error: () => {} },
    );
  const lose = async () => {
    all.peer()?.closed("cut");
    while (!all.thread.lost) await new Promise(setImmediate);
  };
  const back = async () => {
    all.asked.length = 0;
    all.thread.nudge();
    await all.open();
    while (all.thread.lost) await new Promise(setImmediate);
  };
  const settle = () => new Promise(setImmediate);
  return { ...all, results, opened, lose, back, settle };
}

test("an edit stays on the page until the worker has saved it", async () => {
  const { thread, said, asked, next, results, opened, lose, back, settle } = await editing();
  opened("1", "before", "/a/notes.md");
  thread.write("mine");
  await lose();
  assert.equal(thread.editor?.text, "mine");
  assert.match(thread.editor?.problem ?? "", /Not connected/);

  // Saved while there is no connection, so it goes out with the next one.
  thread.saveEditor();
  await back();
  const save = await next("_makima/ui/editor/save");
  assert.deepEqual(save.params, { edit: "1", content: "mine" });
  save.done(null);
  await settle();
  assert.equal(thread.editor, undefined);
  assert.deepEqual([results, said], [[], []], "nobody waited, and nothing is wrong");

  // The worker is another one, and knows nothing of the edit.
  opened("2", "before", "/a/notes.md");
  thread.write("again");
  await lose();
  await back();
  thread.saveEditor();
  (await next("_makima/ui/editor/save")).failed(new RpcError(-32603, "unknown edit"));
  await settle();
  assert.match(thread.editor?.problem ?? "", /unknown edit. Your text is only here/);
  opened("3", "before", "/a/notes.md");
  assert.equal(thread.editor?.text, "again", "offered again for the same file");
  assert.match(thread.editor?.problem ?? "", /\/a\/notes.md/);
  asked.length = 0;
  thread.saveEditor();
  (await next("_makima/ui/editor/save")).done(null);
  await settle();
  assert.deepEqual(results, ["3"]);
  thread.leave();
});

test("an edit does not go to another file of the same name and content", async () => {
  for (const [first, second] of [["/a/notes.md", "/b/notes.md"], [undefined, undefined]]) {
    const { thread, said, opened, lose, back } = await editing();
    opened("1", "", first);
    thread.write("for a");
    await lose();
    await back();
    opened("2", "", second);
    assert.equal(thread.editor?.text, "");
    assert.deepEqual(thread.editor?.earlier, [{ name: first ?? "notes.md", text: "for a" }]);
    assert.equal(thread.hasUnsaved, true);
    // To cancel the one does not throw the other away.
    thread.closeEditor();
    assert.deepEqual(said, [`${first ?? "notes.md"} was not saved:\nfor a`]);
    thread.leave();
  }
});

test("another file that has the text already is no sign that it was saved", async () => {
  for (const [first, second] of [["/a/notes.md", "/b/notes.md"], [undefined, undefined]]) {
    const { thread, said, opened, lose, back } = await editing();
    opened("1", "TODO", first);
    thread.write("done");
    await lose();
    await back();
    opened("2", "done", second);
    assert.deepEqual(thread.editor?.earlier, [{ name: first ?? "notes.md", text: "done" }]);
    assert.equal(thread.hasUnsaved, true);
    thread.closeEditor();
    assert.deepEqual(said, [`${first ?? "notes.md"} was not saved:\ndone`]);
    thread.leave();
  }
  // In the same file it is one.
  const { thread, said, opened, lose, back } = await editing();
  opened("1", "TODO", "/a/notes.md");
  thread.write("done");
  await lose();
  await back();
  opened("2", "done", "/a/notes.md");
  assert.equal(thread.hasUnsaved, false);
  thread.closeEditor();
  assert.deepEqual(said, []);
  thread.leave();
});

test("a second editor waits for the first, and both are answered", async () => {
  const { thread, results, opened, lose } = await editing();
  opened("1", "one", "/a");
  opened("2", "two", "/b");
  assert.equal(thread.editor?.text, "one");
  thread.closeEditor();
  assert.deepEqual([thread.editor?.text, results], ["two", ["1"]]);
  opened("3", "three", "/c");
  await lose();
  thread.closeEditor();
  assert.equal(thread.editor, undefined, "the lost worker wants nothing any more");
  thread.leave();
});

test("what nobody saved is said when the thread is left", async () => {
  const { thread, said, opened, lose } = await editing();
  opened("1", "before", "/a/notes.md");
  thread.write("mine");
  await lose();
  thread.saveEditor();
  thread.leave();
  assert.deepEqual(said, ["/a/notes.md was not saved:\nmine"]);
});

test("a turn or a compaction that failed says so until something new begins", async () => {
  const { thread, open, event } = followed();
  await open();
  const failure = () => thread.failures.get(ROOT);
  const user_message = "the key is not valid";
  event({ type: "turn_outcome", outcome: { status: "failed", failure: { user_message } } });
  assert.equal(failure(), user_message);
  event({ type: "text_delta", text: "x" });
  assert.equal(failure(), undefined);
  event({ type: "compaction_done", status: "failed", error: "too long", reported: true });
  assert.match(failure() ?? "", /compaction failed: too long/);
  event({ type: "turn_outcome", outcome: { status: "completed" } });
  assert.equal(failure(), undefined);
  thread.leave();
});

test("a login that was renewed is answered with nothing", async () => {
  const { thread, open, peer } = followed();
  await open();
  const answers: unknown[] = [];
  const reply = { result: (value: unknown) => answers.push(value), error: () => {} };
  const ask = { agent_id: ROOT, ask_id: "1" };
  peer()?.request("_makima/auth/required", { session_id: "t", ask, subagent: { name: "scout" } }, reply);
  const [login] = thread.asks;
  assert.deepEqual([login?.kind, login?.from], ["login", "scout"]);
  if (login) thread.answer(login, null);
  assert.deepEqual([answers, thread.asks], [[null], []]);
  thread.leave();
});
