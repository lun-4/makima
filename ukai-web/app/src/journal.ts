// The conversation of each agent, put together from the records of a thread's journal. Worker and
// daemon send the same records, so a thread reads the same with a worker and without one.

export type Block =
  | { type: "text"; text: string }
  | { type: "thinking"; thinking: string }
  | { type: "redacted_thinking" }
  | { type: "tool_use"; id: string; name: string; input: unknown }
  | { type: "tool_result"; tool_use_id: string; content: string; is_error?: boolean }
  | { type: "image"; source: { media_type: string; data: string } };

export type StoredMessage = {
  role: "user" | "assistant";
  content?: Block[];
  display_text?: string | null;
  kind?: string;
};

export type JournalRecord =
  | { t: "group"; records: JournalRecord[] }
  | { t: "msg"; id: string; agent: string; d: StoredMessage }
  | { t: "input"; d: { agent?: string | null }; messages: [string, StoredMessage][] }
  | { t: "compaction"; agent: string; messages: StoredMessage[]; ids?: string[] }
  | { t: "fork"; agent: string; target?: string | null; note_id: string; note: string }
  | { t: "agent"; d: { id: string; parent?: string | null; label?: string | null } }
  | { t: "post"; d: { agent?: string | null; post: { text: string; level?: string } } }
  | { t: "title"; title: string }
  | { t: "header" | "state" | "history" | "out" | "usage" | "meta" | "draft" };

export type Picture = { type: string; data: string };
export type Item = { key: string } & (
  | { kind: "user"; text: string; pictures: Picture[] }
  | { kind: "agent"; text: string }
  | { kind: "thinking"; text: string }
  | { kind: "tool"; id: string; name: string; input: unknown }
  | { kind: "note"; text: string }
);

type Entry = { before: Entry | undefined; items: Item[]; length: number };
export type Result = { content: string; is_error: boolean };

const SUMMARIZED = "Everything above was summarized for the model.";

class Conversation {
  #last: Entry | undefined;
  #known = new Map<string, Entry | undefined>();
  #shown: { of: Entry | undefined; items: Item[] } = { of: undefined, items: [] };

  get length(): number {
    return this.#last?.length ?? 0;
  }

  add(id: string, items: Item[]): void {
    this.#last = { before: this.#last, items, length: this.length + 1 };
    this.#known.set(id, this.#last);
  }

  /** A message that a fork may go back to and that is not shown again. */
  alias(id: string): void {
    this.#known.set(id, this.#last);
  }

  goBack(to: string | null | undefined): void {
    this.#last = to ? this.#known.get(to) : undefined;
  }

  items(): Item[] {
    if (this.#shown.of === this.#last) return this.#shown.items;
    const added: Item[][] = [];
    let at = this.#last;
    // What was shown before is usually the beginning of what is shown now.
    while (at && at !== this.#shown.of) {
      added.push(at.items);
      at = at.before;
    }
    const begin = at ? this.#shown.items : [];
    this.#shown = { of: this.#last, items: [...begin, ...added.reverse().flat()] };
    return this.#shown.items;
  }
}

export class Journal {
  root: string | undefined;
  title = "";
  labels = new Map<string, string>();
  results = new Map<string, Result>();
  #conversations = new Map<string, Conversation>();

  /** Every agent that said something, the main one first. */
  agents(): string[] {
    const all = [...this.#conversations.keys()];
    return all.sort((one, other) => Number(other === this.root) - Number(one === this.root));
  }

  items(agent: string | undefined): Item[] {
    return (agent !== undefined && this.#conversations.get(agent)?.items()) || [];
  }

  #of(agent: string): Conversation {
    this.root ??= agent;
    let found = this.#conversations.get(agent);
    if (!found) {
      found = new Conversation();
      this.#conversations.set(agent, found);
    }
    return found;
  }

  /** Tells which agents have a new answer of the model, so that its stream is over. */
  apply(record: JournalRecord): string[] {
    switch (record.t) {
      case "group":
        return record.records.flatMap((inner) => this.apply(inner));
      case "msg":
        return this.#say(record.agent, record.id, record.d);
      case "input": {
        const agent = record.d.agent;
        return agent ? record.messages.flatMap(([id, said]) => this.#say(agent, id, said)) : [];
      }
      case "compaction": {
        const conversation = this.#of(record.agent);
        const key = `compacted ${conversation.length}`;
        conversation.add(key, [{ key, kind: "note", text: SUMMARIZED }]);
        for (const id of record.ids ?? []) conversation.alias(id);
        return [record.agent];
      }
      case "fork": {
        const conversation = this.#of(record.agent);
        conversation.goBack(record.target);
        conversation.add(record.note_id, []);
        return [record.agent];
      }
      case "agent": {
        const { id, parent, label } = record.d;
        if (!parent) this.root = id;
        if (label) this.labels.set(id, label);
        return [];
      }
      case "post": {
        const agent = record.d.agent ?? this.root;
        if (agent) {
          const conversation = this.#of(agent);
          const key = `post ${conversation.length}`;
          conversation.add(key, [{ key, kind: "note", text: record.d.post.text }]);
        }
        return [];
      }
      case "title":
        this.title = record.title;
        return [];
      default:
        return [];
    }
  }

  #say(agent: string, id: string, message: StoredMessage): string[] {
    for (const block of message.content ?? []) {
      if (block.type === "tool_result") {
        const { content, is_error = false } = block;
        this.results.set(block.tool_use_id, { content, is_error });
      }
    }
    this.#of(agent).add(id, shown(id, message));
    return message.role === "assistant" ? [agent] : [];
  }
}

function shown(id: string, message: StoredMessage): Item[] {
  const content = message.content ?? [];
  if (message.role === "user") {
    if (message.kind === "observation" || message.display_text === "") return [];
    const texts = content.flatMap((block) => (block.type === "text" ? [block.text] : []));
    const text = message.display_text ?? texts.find((text) => text.trim()) ?? "";
    const pictures = content.flatMap((block) =>
      block.type === "image" ? [{ type: block.source.media_type, data: block.source.data }] : [],
    );
    return text || pictures.length ? [{ key: id, kind: "user", text, pictures }] : [];
  }
  return content.flatMap((block, index): Item[] => {
    const key = `${id} ${index}`;
    switch (block.type) {
      case "text":
        return block.text.trim() ? [{ key, kind: "agent", text: block.text }] : [];
      case "thinking":
        return block.thinking.trim() ? [{ key, kind: "thinking", text: block.thinking }] : [];
      case "tool_use":
        return [{ key, kind: "tool", id: block.id, name: block.name, input: block.input }];
      default:
        return [];
    }
  });
}

/** Where a replay goes on after a lost link: only where everything that came is saved for sure. */
export class Cursor {
  logVersion: number | undefined;
  #next: number | undefined;
  #saved: number | undefined;
  #startingOver = false;

  started(after: number | undefined): void {
    this.#saved = after;
    this.#next = after === undefined ? undefined : after + 1;
    this.#startingOver = after === undefined;
  }

  received(ord: number | undefined, live: boolean): void {
    if (live) {
      if (this.#next !== undefined) this.#next += 1;
      return;
    }
    this.#saved = ord;
    this.#next = ord === undefined ? undefined : ord + 1;
  }

  caughtUp(logVersion: number | undefined, next: number | undefined): void {
    this.logVersion = logVersion;
    this.#next = next;
    this.#startingOver = false;
  }

  saved(ord: number): void {
    this.#saved = ord;
  }

  after(): number | undefined {
    if (this.#saved === undefined || this.#startingOver) return undefined;
    return this.#next === this.#saved + 1 ? this.#saved : undefined;
  }
}
