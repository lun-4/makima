// JSON-RPC 2.0, one message per line, both ways.

import type * as Worker from "./generated/makima.ts";
import type * as Ukai from "./generated/ukai.ts";
import type { JournalRecord } from "./journal.ts";
import { type Open, type Pipe, Lines } from "./wire.ts";

// A connection speaks the daemon's protocol, and a worker's once a thread is opened on it.
export type Requests = Ukai.Requests & Worker.Requests & Record<typeof Ukai.HELLO, Ukai.Hello>;
export type Answers = Ukai.Answers & Worker.Answers & Record<typeof Ukai.HELLO, Ukai.Welcome>;
type Asked = keyof Requests & keyof Answers;
type News = Omit<Worker.News, typeof Worker.JOURNAL> &
  Record<typeof Worker.JOURNAL, Worker.JournalEvent<JournalRecord>> &
  Record<typeof Ukai.EVENT, Ukai.Event>;
/** Some actions ask for an answer, which each of them says itself. */
type Questions = Worker.Questions & Record<typeof Worker.UI_ACTION, Worker.UiAction>;
type Replies = Worker.Replies & Record<typeof Worker.UI_ACTION, unknown>;

/** What the other end says by itself: a method with its params. */
export type Notice = { [M in keyof News]: [method: M, params: News[M]] }[keyof News];
export type Question = {
  [M in keyof Questions & keyof Replies]: [method: M, params: Questions[M], reply: Reply<Replies[M]>];
}[keyof Questions & keyof Replies];

/** What failures that a client acts on have beside their message. */
type Failures = Record<typeof Ukai.CONFIRM_CODE, Ukai.CopyPlan> &
  Record<typeof Ukai.PRIMARY_OFFLINE_CODE, Ukai.CopyInfo[] | undefined>;

export class RpcError extends Error {
  readonly code: number;
  readonly data: unknown;

  constructor(code: number, message: string, data?: unknown) {
    super(message);
    this.code = code;
    this.data = data;
  }
}

export function isFailure<C extends keyof Failures>(error: unknown, code: C): error is RpcError & { data: Failures[C] } {
  return error instanceof RpcError && error.code === code;
}

export type Reply<T> = {
  result: (value: T) => void;
  error: (code: number, message: string) => void;
};

export interface Peer {
  notice(...notice: Notice): void;
  request(...question: Question): void;
  closed(reason: string): void;
}

type Id = number | string;
type Message = {
  id?: Id | null;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
};
type Waiting = { done(value: unknown): void; failed(error: Error): void };

/** The code when the link ended before an answer came. */
export const LOST = -1;

export class Rpc {
  /** Who hears what the other end says by itself. */
  peer: Peer;
  #pipe: Pipe | undefined;
  #waiting = new Map<Id, Waiting>();
  #lastId = 0;
  #closed: string | undefined;

  private constructor(peer: Peer) {
    this.peer = peer;
  }

  static async open(open: Open, peer: Peer): Promise<Rpc> {
    const rpc = new Rpc(peer);
    const lines = new Lines();
    rpc.#pipe = await open({
      bytes: (chunk) => {
        for (const line of lines.push(chunk)) rpc.#hear(line);
      },
      closed: (reason) => rpc.#end(reason),
    });
    if (rpc.#closed !== undefined) throw new RpcError(LOST, rpc.#closed);
    return rpc;
  }

  /** Also gives the id, which some notices name besides the answer. */
  ask<M extends Asked>(method: M, params: Requests[M]): { id: number; answer: Promise<Answers[M]> } {
    const id = ++this.#lastId;
    const answer = new Promise<Answers[M]>((done, failed) => {
      if (this.#closed !== undefined) {
        failed(new RpcError(LOST, this.#closed));
        return;
      }
      this.#waiting.set(id, { done: done as (value: unknown) => void, failed });
      this.#send({ id, method, params });
    });
    return { id, answer };
  }

  request<M extends Asked>(method: M, params: Requests[M]): Promise<Answers[M]> {
    return this.ask(method, params).answer;
  }

  notify<M extends keyof Worker.Notices>(method: M, params: Worker.Notices[M]): void {
    this.#send({ method, params });
  }

  close(): void {
    this.#pipe?.close();
    this.#end("closed");
  }

  #send(message: Message): void {
    if (this.#closed !== undefined) return;
    const line = `${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`;
    this.#pipe?.send(new TextEncoder().encode(line));
  }

  #hear(line: string): void {
    const message: Message = JSON.parse(line);
    const { id, method, params, error } = message;
    if (method !== undefined) {
      // From here on the method says what the params are. One that is newer than this page is no
      // case of anybody.
      if (id === undefined || id === null) {
        this.peer.notice(...([method, params] as Notice));
        return;
      }
      const reply: Reply<unknown> = {
        result: (value) => this.#send({ id, result: value ?? null }),
        error: (code, text) => this.#send({ id, error: { code, message: text } }),
      };
      this.peer.request(...([method, params, reply] as Question));
      return;
    }
    if (id === undefined || id === null) {
      if (error) this.#end(error.message);
      return;
    }
    const waiting = this.#waiting.get(id);
    this.#waiting.delete(id);
    if (error) waiting?.failed(new RpcError(error.code, error.message, error.data));
    else waiting?.done(message.result);
  }

  #end(reason: string): void {
    if (this.#closed !== undefined) return;
    this.#closed = reason;
    for (const waiting of this.#waiting.values()) waiting.failed(new RpcError(LOST, reason));
    this.#waiting.clear();
    this.peer.closed(reason);
  }
}

export function textOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
