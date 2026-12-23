// Bytes to a daemon and back, and the lines in them.

const LINE_END = 10;
/** The daemon takes no longer messages. Several count as one stream of bytes. */
const MESSAGE_BYTES = 256 * 1024;

export interface Heard {
  bytes(chunk: Uint8Array): void;
  closed(reason: string): void;
}

export interface Pipe {
  send(bytes: Uint8Array): void;
  close(): void;
}

export type Open = (heard: Heard) => Promise<Pipe>;

export function chunks(bytes: Uint8Array, size = MESSAGE_BYTES): Uint8Array[] {
  const found: Uint8Array[] = [];
  for (let at = 0; at < bytes.length; at += size) found.push(bytes.subarray(at, at + size));
  return found;
}

/** To the daemon that sent this page. */
export const openSocket: Open = (heard) =>
  new Promise((opened, failed) => {
    const socket = new WebSocket(`ws://${location.host}/socket`);
    socket.binaryType = "arraybuffer";
    socket.onopen = () =>
      opened({
        send: (bytes) => {
          for (const chunk of chunks(bytes)) socket.send(chunk as Uint8Array<ArrayBuffer>);
        },
        close: () => socket.close(),
      });
    socket.onmessage = (event: MessageEvent<ArrayBuffer>) => heard.bytes(new Uint8Array(event.data));
    socket.onclose = () => {
      failed(new Error("the daemon does not answer"));
      heard.closed("the daemon hung up");
    };
  });

/** Puts lines together that come in pieces, which may cut a letter in two. */
export class Lines {
  #parts: Uint8Array[] = [];
  #decoder = new TextDecoder();

  push(chunk: Uint8Array): string[] {
    const lines: string[] = [];
    let from = 0;
    for (let end = chunk.indexOf(LINE_END); end >= 0; end = chunk.indexOf(LINE_END, from)) {
      this.#parts.push(chunk.subarray(from, end));
      lines.push(this.#take());
      from = end + 1;
    }
    if (from < chunk.length) this.#parts.push(chunk.slice(from));
    return lines;
  }

  #take(): string {
    let line = "";
    for (const part of this.#parts) line += this.#decoder.decode(part, { stream: true });
    this.#parts = [];
    return line + this.#decoder.decode();
  }
}
