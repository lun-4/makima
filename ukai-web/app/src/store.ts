import { useSyncExternalStore } from "react";

/** Something that changes, and that the screen follows. Many changes at once are drawn once. */
export class Store {
  #listeners = new Set<() => void>();
  #version = 0;
  #pending = false;

  changed(): void {
    if (this.#pending) return;
    this.#pending = true;
    // Not an animation frame: those stop while the page is in the background.
    setTimeout(() => {
      this.#pending = false;
      this.#version += 1;
      for (const listener of this.#listeners) listener();
    }, 16);
  }

  subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  };

  version = (): number => this.#version;
}

export function useStore<S extends Store>(store: S): S {
  useSyncExternalStore(store.subscribe, store.version);
  return store;
}
