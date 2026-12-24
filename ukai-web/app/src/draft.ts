// The images of the message that is being written. To read one takes a moment, and a message that is
// sent meanwhile waits for it.

import type { ContentBlock } from "./generated/makima.ts";
import { textOf } from "./rpc.ts";

const PICTURES = ["image/png", "image/jpeg", "image/gif", "image/webp"];
const MOST_BYTES = 20 * 1024 * 1024;
/** In base64. A worker takes no message above 128 MB, and the text needs some room as well. */
const MOST_TOGETHER = 120 * 1024 * 1024;

export type Picture = { id: number; name: string; type: string; data: string; url: string };

export type Desk = {
  say(text: string, bad: boolean): void;
  changed(): void;
  /** Whom the user writes to, unless that is the main agent. */
  agent(): string | undefined;
  /** Tells why it cannot go out now, if it cannot. */
  send(text: string, pictures: Picture[], agent: string | undefined): string | undefined;
};

function base64(bytes: Uint8Array): string {
  let text = "";
  for (let at = 0; at < bytes.length; at += 0x8000) {
    text += String.fromCharCode(...bytes.subarray(at, at + 0x8000));
  }
  return btoa(text);
}

export class Draft {
  static readonly types = PICTURES;
  /** Changes when the thread is left and opened again. */
  desk: Desk;
  /** What is in the field. */
  text = "";
  pictures: Picture[] = [];
  /** The text of a message that goes out once every image is read. */
  held: string | undefined;
  /** Whom it is for, once it is held or its thread is left. */
  agent: string | undefined;
  /** How many messages went out, for the field to know when it is to be empty. */
  sent = 0;
  /** How many messages came back into the field. */
  taken = 0;
  /** How many images are still being read. */
  reading = 0;
  /** Nobody sees the field any more. */
  left = false;
  #count = 0;

  constructor(desk: Desk) {
    this.desk = desk;
  }

  get isEmpty(): boolean {
    return !this.text && !this.pictures.length && !this.reading;
  }

  async add(files: Iterable<File>): Promise<void> {
    if (this.held !== undefined) return this.desk.say("The message before this one still waits for its images", true);
    const all = [...files];
    this.reading += all.length;
    this.desk.changed();
    for (const file of all) {
      try {
        await this.#read(file);
      } catch (error) {
        this.#keep(textOf(error));
      }
      this.reading -= 1;
      if (!this.reading && this.held !== undefined) this.#deliver(this.held);
      this.desk.changed();
    }
  }

  async #read(file: File): Promise<void> {
    const { name, type, size } = file;
    if (!PICTURES.includes(type)) throw new Error(`${name} is no PNG, JPEG, GIF or WebP image`);
    if (size > MOST_BYTES) throw new Error(`${name} is larger than 20 MB`);
    let bytes: ArrayBuffer;
    try {
      bytes = await file.arrayBuffer();
    } catch (error) {
      throw new Error(`${name} cannot be read: ${textOf(error)}`);
    }
    const data = base64(new Uint8Array(bytes));
    const together = this.pictures.reduce((sum, picture) => sum + picture.data.length, data.length);
    if (together > MOST_TOGETHER) throw new Error(`${name} does not fit: the images are too large together`);
    const picture = { id: ++this.#count, name, type, data, url: URL.createObjectURL(file) };
    this.pictures = [...this.pictures, picture];
  }

  remove(gone: Picture): void {
    URL.revokeObjectURL(gone.url);
    this.pictures = this.pictures.filter((picture) => picture !== gone);
    this.desk.changed();
  }

  /** Puts a message that waited back into the field, which is empty. */
  takeBack(text: string, blocks: ContentBlock[]): void {
    this.text = text;
    this.pictures = blocks.flatMap((block) => {
      if (block.type !== "image") return [];
      const { data, mimeType: type } = block;
      const bytes = Uint8Array.from(atob(data), (letter) => letter.charCodeAt(0));
      const url = URL.createObjectURL(new Blob([bytes], { type }));
      const id = ++this.#count;
      return [{ id, name: `image ${id}`, type, data, url }];
    });
    this.taken += 1;
    this.desk.changed();
  }

  /** Sends the message, now or once its images are read. */
  send(text: string): void {
    if (this.held !== undefined) return;
    this.agent = this.desk.agent();
    if (this.reading) this.held = text;
    else if (text || this.pictures.length) this.#deliver(text);
    this.desk.changed();
  }

  /** The user wants to go on writing instead. */
  release(): void {
    this.held = undefined;
    this.desk.changed();
  }

  #deliver(text: string): void {
    const refusal = this.desk.send(text, this.pictures, this.agent);
    if (refusal !== undefined) return this.#keep(refusal);
    this.held = undefined;
    this.text = "";
    this.sent += 1;
    for (const picture of this.pictures) URL.revokeObjectURL(picture.url);
    this.pictures = [];
  }

  /** A message that waited does not go out without what belongs to it. It stays in the field. */
  #keep(reason: string): void {
    const { held } = this;
    this.held = undefined;
    if (held === undefined) return this.desk.say(reason, true);
    const lost = this.left ? `:\n${held}` : "";
    this.desk.say(`${reason}. The message was not sent${lost}`, true);
  }
}
