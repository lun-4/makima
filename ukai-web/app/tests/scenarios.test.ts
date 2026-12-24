// Plays ukai-core/scenarios against today's client. What a step means is in
// .agents/makima-plans/120-ukai-core-behaviour.md. A scenario that this client fails says so, and is
// expected to fail until the client is right.

import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { type TestContext, test } from "node:test";
import { type Action, Client, type Stored } from "./client.ts";
import { type Fields, type Json, type Stream, World } from "./world.ts";

const FOLDER = new URL("../../../ukai-core/scenarios/", import.meta.url);
const NOW = 1_798_140_600_000;
const TICK_MS = 50;
/** Enough for whatever one message sets off. */
const ROUNDS = 30;

type Step =
  | Action
  | { include: string }
  | { wait: number }
  | { see: Fields }
  | { see_no: string }
  | { image: string; is: "read" | "failed" }
  | { daemon: "gone" | "back"; why?: string }
  | { hello: Fields }
  | { dial: string; relay?: string | null }
  | { no_dial: true }
  | { only_dial: string }
  | { keys: number }
  | { link: string; up: string }
  | { link: string; fails: string }
  | { on: string; expect: Fields; as?: string; without?: string[] }
  | { on: string; never: Fields }
  | { on: string; whenever: Fields; result?: Json; error?: Fields }
  | { on: string; expect_one: Fields[] }
  | { on: string; skip: true }
  | { on: string; say: Fields | Fields[] }
  | { on: string; raw: string; then?: Fields }
  | { on: string; answer: string; result?: Json; error?: Fields }
  | { on: string; cut: string }
  | { on: string; closed: boolean };
type Scenario = {
  about: string;
  behaviour: string[];
  over?: "net";
  stored?: Stored;
  fails_today?: { web?: string; app?: string };
  steps: Step[];
};

function read<T>(name: string): T {
  return JSON.parse(readFileSync(new URL(name, FOLDER), "utf8")) as T;
}

function flat(steps: Step[]): Step[] {
  return steps.flatMap((step) => ("include" in step ? flat(read<Step[]>(step.include)) : [step]));
}

const isFields = (value: Json | undefined): value is Fields =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** Where `value` is not what `wanted` says. A field that `wanted` does not name may be anything. */
function differences(wanted: Json, value: Json | undefined, at = ""): string[] {
  const no = [`${at || "it"} is ${JSON.stringify(value)} and not ${JSON.stringify(wanted)}`];
  if (Array.isArray(wanted)) {
    if (!Array.isArray(value) || value.length !== wanted.length) return no;
    return wanted.flatMap((one, index) => differences(one, value[index], `${at}[${index}]`));
  }
  if (!isFields(wanted)) return wanted === value ? [] : no;
  const { has, ...rest } = wanted;
  if (typeof has === "string") return typeof value === "string" && value.includes(has) ? [] : no;
  if (!isFields(value)) return no;
  return Object.entries(rest).flatMap(([key, one]) => differences(one, value[key], at ? `${at}.${key}` : key));
}

function fieldAt(value: Json | undefined, path: string): Json | undefined {
  return path.split(".").reduce<Json | undefined>((at, key) => (isFields(at) ? at[key] : undefined), value);
}

class Player {
  readonly #world = new World();
  readonly #client: Client;
  readonly #test: TestContext;
  /** Requests of the client that the scenario gave a name. */
  readonly #asked = new Map<string, Json>();

  constructor(context: TestContext, { over, stored }: Scenario) {
    this.#test = context;
    this.#world.welcome = read<Fields>("parts/welcome.json");
    this.#world.install();
    this.#client = new Client(over === "net", stored);
  }

  async settle(): Promise<void> {
    for (let round = 0; round < ROUNDS; round++) {
      this.#client.draw();
      await new Promise((done) => setImmediate(done));
    }
  }

  async play(step: Step): Promise<void> {
    const world = this.#world;
    if ("user" in step) {
      if (step.user === "restart") world.cut("the client ended");
      this.#client.do(step);
    }
    else if ("see" in step) this.#see(step.see);
    else if ("see_no" in step) {
      const there = fieldAt(this.#client.look(), step.see_no) ?? null;
      assert.equal(there, null, `${step.see_no} is there`);
    } else if ("on" in step) this.#on(step);
    else if ("wait" in step) {
      for (let left = step.wait; left > 0; left -= TICK_MS) {
        this.#test.mock.timers.tick(Math.min(left, TICK_MS));
        await this.settle();
      }
    } else if ("image" in step) this.#client.image(step.image, step.is === "read" ? "read" : "fail");
    else if ("daemon" in step) {
      world.isGone = step.daemon === "gone";
      if (world.isGone) world.cut(step.why ?? "gone");
    } else if ("hello" in step) world.welcome = step.hello;
    else if ("dial" in step) {
      const dial = world.dials.find(({ node }) => node === step.dial);
      assert.ok(dial, `${step.dial} is not dialed`);
      if (step.relay !== undefined) assert.equal(dial.relay, step.relay, "the relay of the dial");
    } else if ("keys" in step) assert.equal(world.keys.size, step.keys, "the keys that this device had");
    else if ("only_dial" in step) assert.deepEqual(world.dials.map(({ node }) => node), [step.only_dial]);
    else if ("no_dial" in step) assert.deepEqual(world.dials.map(({ node }) => node), []);
    else if ("link" in step) {
      const at = world.dials.findIndex(({ node }) => node === step.link);
      const [dial] = at < 0 ? [] : world.dials.splice(at, 1);
      assert.ok(dial, `${step.link} is not dialed`);
      if ("up" in step) dial.up(step.up);
      else dial.fail(step.fails);
    } else throw new Error(`nobody knows the step ${JSON.stringify(step)}`);
  }

  #see({ notices, ...wanted }: Fields): void {
    const wrong = differences(wanted, this.#client.look());
    if (notices !== undefined) wrong.push(...differences(notices, this.#client.notices.splice(0), "notices"));
    assert.deepEqual(wrong, []);
  }

  #on(step: Extract<Step, { on: string }>): void {
    const { on } = step;
    if ("expect" in step) {
      const { expect, as, without = [] } = step;
      const fits = (sent: Fields) =>
        !differences(expect, sent).length && without.every((path) => fieldAt(sent, path) === undefined);
      const stream = this.#world.find(on, ({ sent }) => sent.some(fits));
      const at = stream?.sent.findIndex(fits) ?? -1;
      const others = (stream ? [stream] : this.#world.streams).flatMap(({ sent }) => sent);
      assert.ok(at >= 0, `${on} gets no ${JSON.stringify(expect)}, only ${JSON.stringify(others)}`);
      const [found] = stream?.sent.splice(at, 1) ?? [];
      if (as) this.#asked.set(as, found?.["id"] ?? null);
      return;
    }
    if ("never" in step) {
      const sent = this.#world.streams.flatMap((stream) => stream.sent);
      const found = sent.filter((one) => !differences(step.never, one).length);
      assert.deepEqual(found, [], `${on} gets what it should not`);
      return;
    }
    if ("skip" in step) {
      for (const stream of this.#world.streams) if (stream.name === on) stream.sent = [];
      return;
    }
    if ("whenever" in step) {
      const { whenever, result = null, error } = step;
      const fits = (sent: Fields) => !differences(whenever, sent).length;
      this.#world.always.push({ fits, answer: error ? { error } : { result } });
      return;
    }
    if ("expect_one" in step) {
      const sent = this.#world.streams.filter(({ name }) => name === on).flatMap((stream) => stream.sent);
      const found = step.expect_one.filter((one) => sent.some((message) => !differences(one, message).length));
      assert.equal(found.length, 1, `${on} gets ${JSON.stringify(sent)}`);
      return;
    }
    const stream = this.#world.streams.findLast(({ name }) => name === on);
    assert.ok(stream, `nothing happened on ${on} yet`);
    if ("say" in step) this.#say(stream, [step.say].flat());
    else if ("raw" in step) stream.say(step.raw, ...(step.then ? [JSON.stringify(step.then)] : []));
    else if ("answer" in step) {
      const { answer, result, error } = step;
      assert.ok(this.#asked.has(answer), `nobody asked ${answer}`);
      const said = error ? { error } : { result: result ?? null };
      stream.say(JSON.stringify({ jsonrpc: "2.0", id: this.#asked.get(answer), ...said }));
    } else if ("cut" in step) stream.end(step.cut);
    else assert.equal(stream.isOver, step.closed, `whether ${on} is closed`);
  }

  /** `{"$id": name}` stands for the id of a request that the client made. */
  #say(stream: Stream, messages: Fields[]): void {
    for (const message of messages) {
      const line = JSON.stringify(message, (_, value) => {
        const name = isFields(value) ? value["$id"] : undefined;
        return typeof name === "string" ? this.#asked.get(name) : value;
      });
      stream.say(line);
    }
  }

  end(): void {
    this.#client.do({ user: "leave" });
    this.#client.draw();
    this.#client.do({ user: "forget" });
  }
}

async function play(context: TestContext, scenario: Scenario): Promise<void> {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: NOW });
  const player = new Player(context, scenario);
  await player.settle();
  try {
    for (const [index, step] of flat(scenario.steps).entries()) {
      try {
        await player.play(step);
        await player.settle();
      } catch (error) {
        throw new Error(`step ${index + 1}, ${JSON.stringify(step).slice(0, 200)}: ${String(error)}`);
      }
    }
  } finally {
    player.end();
  }
}

for (const file of readdirSync(FOLDER).filter((name) => name.endsWith(".json")).sort()) {
  const scenario = read<Scenario>(file);
  test(`${file}: ${scenario.about}`, async (context) => {
    const known = scenario.fails_today?.web;
    if (known === undefined) return play(context, scenario);
    let problem: unknown;
    await play(context, scenario).catch((error) => (problem = error));
    assert.ok(problem, `the web client does this now, so take the mark away: ${known}`);
    context.diagnostic(String(problem));
  });
}
