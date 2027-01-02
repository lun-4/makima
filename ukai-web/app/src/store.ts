// What there is to see, in one object that React reads. What did not change stays the same object, so
// only what shows something else is drawn again.

import type {
  Agent,
  Contact,
  Item,
  Live,
  Machine,
  NewThread,
  Notice,
  Place,
  Project,
  Revocation,
  Thread,
  SessionPart,
  View,
} from "./generated/core.ts";

/** The value that a part of a thread has in its view. */
type Part<Name extends string> = Extract<SessionPart, Record<Name, unknown>>[Name];
type Body = Part<"body">;

/** A thread that is open, as the agent on screen has it. */
export type Followed = {
  link: Part<"link">;
  title: string;
  agents: Agent[];
  shown: string | null;
  /** Where `items` begin in the conversation. The user can have those before. */
  first: number;
  items: Item[];
  live: Omit<Live, "is_anew">;
  /** Of calls that were on screen. */
  bodies: Record<string, Body>;
  asks: Part<"asks">;
  answers: Part<"answers">;
  status: Part<"status">;
  waiting: Part<"waiting">;
  draft: Part<"draft">;
  setup: Part<"setup">;
  dialog: Part<"dialog">;
  /** By name and id. `surfaces.ts` knows their shapes. */
  surfaces: Record<string, Record<number, unknown>>;
};

export type Told = Notice & { id: number };

export type Shown = {
  contact: Contact;
  /** It was connected once, so there is something to look at while it is not. */
  has_lists: boolean;
  name: string;
  machines: Machine[];
  projects: Project[];
  threads: Thread[];
  warning: string | null;
  revocation: Revocation | null;
  new_thread: NewThread | null;
  opened: Record<string, Followed>;
  /** The newest last. */
  notices: Told[];
  /** Where the core wants the user to be next. */
  go: Place | undefined;
};

const SILENCE = { text: "", thinking: "", writer: null, thinker: null, coming: [], retry: null };
export const OPENED: Followed = {
  link: "opening",
  title: "",
  agents: [],
  shown: null,
  first: 0,
  items: [],
  live: SILENCE,
  bodies: {},
  asks: [],
  answers: "taken",
  status: { is_working: false, failure: null, has_plan: false },
  waiting: { sending: [], queued: [], is_moving: false },
  draft: { field: { revision: 0, text: "", caret: 0 }, choices: [], pictures: [], is_held: false, is_earlier: false },
  setup: { config: null, allows_everything: false, thinking: [], modes: [], models: [], tiers: [] },
  dialog: null,
  surfaces: {},
};

export class Store {
  #shown: Shown = {
    contact: "connecting",
    has_lists: false,
    name: "",
    machines: [],
    projects: [],
    threads: [],
    warning: null,
    revocation: null,
    new_thread: null,
    opened: {},
    notices: [],
    go: undefined,
  };
  readonly #listeners = new Set<() => void>();
  #lastNotice = 0;

  read = (): Shown => this.#shown;

  subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  };

  draw(views: View[]): void {
    this.#show(views.reduce<Shown>((shown, view) => this.#with(shown, view), this.#shown));
  }

  say(text: string, isError = false): void {
    this.draw([{ notice: { text, is_error: isError, thread: null, is_kept: false } }]);
  }

  hush(id: number): void {
    this.#show({ ...this.#shown, notices: this.#shown.notices.filter((notice) => notice.id !== id) });
  }

  went(): void {
    this.#show({ ...this.#shown, go: undefined });
  }

  leave(thread: string): void {
    const { [thread]: _, ...opened } = this.#shown.opened;
    this.#show({ ...this.#shown, opened });
  }

  #show(shown: Shown): void {
    this.#shown = shown;
    for (const listener of this.#listeners) listener();
  }

  #with(shown: Shown, view: View): Shown {
    if ("thread" in view) {
      const { thread, part } = view.thread;
      const before = shown.opened[thread] ?? OPENED;
      return { ...shown, opened: { ...shown.opened, [thread]: followed(before, part) } };
    }
    if ("notice" in view) {
      return { ...shown, notices: [...shown.notices, { ...view.notice, id: ++this.#lastNotice }] };
    }
    if ("contact" in view) {
      const { contact } = view;
      const isUp = typeof contact === "object" && "connected" in contact;
      const isOut = typeof contact === "object" && ("out" in contact || "refused" in contact);
      return { ...shown, contact, has_lists: isUp || (shown.has_lists && !isOut) };
    }
    // Each of the others takes the place of the same one before.
    return { ...shown, ...view };
  }
}

export function followed(before: Followed, part: SessionPart): Followed {
  if ("items" in part) return { ...before, ...placed(before, part.items) };
  if ("agents" in part) return { ...before, ...part.agents };
  if ("live" in part) {
    const { is_anew, text, thinking, ...rest } = part.live;
    const { live } = is_anew ? { live: SILENCE } : before;
    return { ...before, live: { ...rest, text: live.text + text, thinking: live.thinking + thinking } };
  }
  if ("body" in part) return { ...before, bodies: { ...before.bodies, [part.body.call]: part.body } };
  if ("surface" in part) {
    const { name, id, state } = part.surface;
    const { [id]: _, ...others } = before.surfaces[name] ?? {};
    const all = state === null ? others : { ...others, [id]: state };
    return { ...before, surfaces: { ...before.surfaces, [name]: all } };
  }
  return { ...before, ...part };
}

/** What the page has goes on without a gap, so `items` touch it on either side or are within. */
function placed(before: Pick<Followed, "first" | "items">, { total, at, items }: Part<"items">) {
  if (!before.items.length) return { first: at, items };
  const first = Math.min(before.first, at);
  const earlier = before.items.slice(0, Math.max(0, at - before.first));
  const later = before.items.slice(Math.max(0, at + items.length - before.first));
  return { first, items: [...earlier, ...items, ...later].slice(0, Math.max(0, total - first)) };
}
