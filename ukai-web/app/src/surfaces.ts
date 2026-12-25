// What the core passes on in the shape of the worker's protocol: what plugins show in a thread, what
// the user does with it, and the setup of an agent. The names are those of the table at the top of
// `ukai-core/src/thread/surfaces.rs`. Every cast is here.

import type { Field, ThreadAction, Written } from "./generated/core.ts";
import type {
  AgentConfig,
  BarEntry,
  BufferSnapshot,
  BuiltinAction,
  HintEntry,
  KeymapEntry,
  ListPicker,
  ModeInfo,
  ModelEntry,
  PickerResult,
  Size,
  ThinkingSetting,
  ToastEntry,
  WinView,
  WindowConfig,
  WindowEvent,
} from "./generated/makima.ts";
import type { Followed } from "./store.ts";

export type WindowState = {
  config: WindowConfig;
  focus: boolean;
  buffer: BufferSnapshot | null;
  size: Size | null;
  cursor: number | null;
  cursor_before: number | null;
  moves: number;
};
export type EditorState = {
  path: string | null;
  file_name: string;
  field: Field;
  is_saving: boolean;
  is_unsaved: boolean;
  is_refused: boolean;
  asks_to_discard: boolean;
  problem: string | null;
  earlier: { name: string; text: string }[];
};
export type Wish = { type: "save" } | { type: "restore"; scroll_top: number } | { type: "follow" };

type States = {
  window: WindowState;
  picker: ListPicker;
  menu: { action: BuiltinAction; anchor: number | null };
  editor: EditorState;
  view: Wish;
  toasts: ToastEntry[];
  bars: { items: BarEntry[]; provider_stale: boolean };
  hints: HintEntry[];
  keymaps: KeymapEntry[];
  title: string;
};
type Events = {
  window: WindowEvent;
  picker: PickerResult | { type: "change"; index: number };
  menu: { type: "close" };
  editor: ({ type: "write" } & Written) | { type: "save" } | { type: "close" } | { type: "discard" };
  view: WinView | null;
  toasts: { type: "dismissed"; id: number };
  bars: { type: "click"; handle: number; span?: string };
  keymaps: { type: "run"; id: number };
};

/** Of what there is only one. */
export const ONLY = 0;

export function surfaces<Name extends keyof States>(thread: Followed, name: Name): [id: number, state: States[Name]][] {
  const states = Object.entries(thread.surfaces[name] ?? {});
  return states.map(([id, state]) => [Number(id), state as States[Name]]);
}

export function surface<Name extends keyof States>(thread: Followed, name: Name): States[Name] | undefined {
  return surfaces(thread, name)[0]?.[1];
}

export function styledOf({ styled }: Followed["bodies"][string]): BufferSnapshot | null {
  return styled as BufferSnapshot | null;
}

export function setupOf({ setup }: Followed) {
  return {
    config: setup.config as AgentConfig | null,
    modes: setup.modes as ModeInfo[],
    models: setup.models as ModelEntry[],
    thinking: setup.thinking.map((choice) => ({ ...choice, setting: choice.setting as ThinkingSetting })),
  };
}

export function touch<Name extends keyof Events>(name: Name, id: number, event: Events[Name]): ThreadAction {
  return { surface: { name, id, event } };
}
