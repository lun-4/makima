import { useSyncExternalStore } from "react";
import type { Store } from "../store.ts";

export function useStore<S extends Store>(store: S): S {
  useSyncExternalStore(store.subscribe, store.version);
  return store;
}
