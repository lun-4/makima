// The files that the user adds to messages. The core says which ones it takes, and gets those in
// base64.

import type { Attached } from "./generated/core.ts";
import type { Shell } from "./shell.ts";

export const PICTURES = ["image/png", "image/jpeg", "image/gif", "image/webp"];
/** So many arguments fit into one call. */
const STEP = 0x8000;

type Added = { thread: string; file: File; isTaken: boolean };

export class Pictures {
  readonly #shell: Shell;
  readonly #added = new Map<number, Added>();
  #last = 0;

  constructor(shell: Shell) {
    this.#shell = shell;
  }

  attach(thread: string, files: Iterable<File>): void {
    for (const file of files) {
      const id = ++this.#last;
      this.#added.set(id, { thread, file, isTaken: false });
      const { name, type, size } = file;
      this.#shell.tell(thread, { compose: { attach: { id, name, media_type: type, bytes: size } } });
    }
  }

  /** To show it. A picture that came back with its message is only in the core. */
  async blob(thread: string, id: number): Promise<Blob | undefined> {
    const added = this.#added.get(id);
    if (added) return added.file;
    const { type, data } = await this.#shell.attachment(thread, id);
    return pictureOf(type, data);
  }

  /** Reads what the core took, and lets go of what it does not have any more. */
  follow(thread: string, shown: Attached[]): void {
    for (const [id, added] of this.#added) {
      if (added.thread !== thread) continue;
      const isShown = shown.some((picture) => picture.id === id);
      if (isShown && !added.isTaken) {
        added.isTaken = true;
        void this.#read(id, added);
      } else if (!isShown && added.isTaken) this.#added.delete(id);
    }
  }

  async #read(id: number, { thread, file }: Added): Promise<void> {
    const read = file.arrayBuffer().then((bytes) => ({ attached: { id, data: base64(new Uint8Array(bytes)) } }));
    const compose = await read.catch((error) => ({ unreadable: { id, reason: String(error?.message ?? error) } }));
    this.#shell.tell(thread, { compose });
  }
}

function base64(bytes: Uint8Array): string {
  let text = "";
  for (let at = 0; at < bytes.length; at += STEP) text += String.fromCharCode(...bytes.subarray(at, at + STEP));
  return btoa(text);
}

/** Only pixels: an SVG could hold a script. */
export function pictureOf(type: string, data: string): Blob | undefined {
  if (!PICTURES.includes(type)) return undefined;
  return new Blob([Uint8Array.from(atob(data), (letter) => letter.charCodeAt(0))], { type });
}
