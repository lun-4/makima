// JSON-RPC 2.0, one message per line, both ways.

import { type Open, type Pipe, Lines } from "./wire.ts";

export class RpcError extends Error {
  readonly code: number;
  readonly data: unknown;

  constructor(code: number, message: string, data?: unknown) {
    super(message);
    this.code = code;
    this.data = data;
  }
}

export type Reply = {
  result(value: unknown): void;
  error(code: number, message: string): void;
};

export interface Peer {
  notice(method: string, params: unknown): void;
  request(method: string, params: unknown, reply: Reply): void;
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
  ask<T>(method: string, params: unknown): { id: number; answer: Promise<T> } {
    const id = ++this.#lastId;
    const answer = new Promise<T>((done, failed) => {
      if (this.#closed !== undefined) {
        failed(new RpcError(LOST, this.#closed));
        return;
      }
      this.#waiting.set(id, { done: done as (value: unknown) => void, failed });
      this.#send({ id, method, params });
    });
    return { id, answer };
  }

  request<T>(method: string, params: unknown): Promise<T> {
    return this.ask<T>(method, params).answer;
  }

  notify(method: string, params: unknown): void {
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
    const message = JSON.parse(line) as Message;
    const { id, method, params, error } = message;
    if (method !== undefined) {
      if (id === undefined || id === null) {
        this.peer.notice(method, params);
        return;
      }
      this.peer.request(method, params, {
        result: (value) => this.#send({ id, result: value ?? null }),
        error: (code, text) => this.#send({ id, error: { code, message: text } }),
      });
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
