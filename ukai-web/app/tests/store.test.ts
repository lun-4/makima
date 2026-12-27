// Runs with `node --test`, which needs nothing installed. What needs a page is tested in a browser,
// in ukai-tests/tests/daemon_workers/web.rs.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { Item, Live, SessionPart } from "../src/generated/core.ts";
import { type Followed, OPENED, Store, followed } from "../src/store.ts";
import { surface, surfaces } from "../src/surfaces.ts";

const note = (text: string): Item => ({ note: { text, is_error: false } });
const texts = ({ items }: Followed) => items.map((item) => ("note" in item ? item.note.text : ""));
const after = (parts: SessionPart[], from = OPENED) => parts.reduce(followed, from);
const items = (total: number, at: number, ...news: string[]): SessionPart => ({
  items: { total, at, items: news.map(note) },
});

test("items come at the end, in the middle and before the first", () => {
  const newest = after([items(5, 3, "d", "e")]);
  assert.deepEqual([newest.first, texts(newest)], [3, ["d", "e"]]);
  const longer = after([items(6, 5, "f"), items(6, 4, "E")], newest);
  assert.deepEqual([longer.first, texts(longer)], [3, ["d", "E", "f"]]);
  const earlier = after([items(6, 1, "b", "c")], longer);
  assert.deepEqual([earlier.first, texts(earlier)], [1, ["b", "c", "d", "E", "f"]]);
  assert.equal(earlier.items[2], longer.items[0], "what did not change is not drawn again");
});

test("a fork cuts items off, and another conversation takes the place of all", () => {
  const before = after([items(4, 1, "b", "c", "d")]);
  assert.deepEqual(texts(after([items(2, 2)], before)), ["b"]);
  assert.deepEqual(texts(after([items(3, 2, "C")], before)), ["b", "C"]);
  const other = after([items(0, 0), items(9, 8, "z")], before);
  assert.deepEqual([other.first, texts(other)], [8, ["z"]]);
});

test("live text goes on until it is void", () => {
  const live = (text: string, is_anew = false): SessionPart => {
    const news: Live = { is_anew, text, thinking: text, writer: null, coming: ["bash"], retry: null };
    return { live: news };
  };
  const written = after([live("one "), live("two")]);
  assert.deepEqual([written.live.text, written.live.thinking, written.live.coming], ["one two", "one two", ["bash"]]);
  assert.equal(after([live("new", true)], written).live.text, "new");
});

test("a surface is there until its state is gone", () => {
  const title = (id: number, state: unknown): SessionPart => ({ surface: { name: "title", id, state } });
  const both = after([title(1, "one"), title(2, "two"), title(1, "ONE")]);
  assert.deepEqual(surfaces(both, "title"), [[1, "ONE"], [2, "two"]]);
  assert.equal(surface(after([title(1, null), title(2, null)], both), "title"), undefined);
});

test("lists stay on screen while the link is gone, and not for somebody who is shut out", () => {
  const store = new Store();
  const has = (contact: Parameters<Store["draw"]>[0][number]) => {
    store.draw([contact]);
    return store.read().has_lists;
  };
  assert.equal(has({ contact: { lost: { since: 0, reason: "" } } }), false);
  assert.equal(has({ contact: { connected: { machine: "desk", is_direct: true } } }), true);
  assert.equal(has({ contact: { lost: { since: 0, reason: "" } } }), true);
  assert.equal(has({ contact: "connecting" }), true);
  assert.equal(has({ contact: { refused: { reason: "" } } }), false);
});

test("every notice stays until it is dismissed, and a thread that was left is forgotten", () => {
  const store = new Store();
  store.draw([{ thread: { thread: "t", part: { title: "x" } } }]);
  store.say("one");
  store.say("two", true);
  const [one] = store.read().notices;
  store.hush(one?.id ?? 0);
  assert.deepEqual(store.read().notices.map(({ text, is_error }) => [text, is_error]), [["two", true]]);
  assert.equal(store.read().opened["t"]?.title, "x");
  store.leave("t");
  assert.deepEqual(store.read().opened, {});
});
