import { createContext, useContext, useSyncExternalStore } from "react";
import type { Shell } from "../shell.ts";
import type { Shown } from "../store.ts";

export const ShellContext = createContext<Shell | undefined>(undefined);

export function useShell(): Shell {
  const shell = useContext(ShellContext);
  if (!shell) throw new Error("this part of the page is outside of the shell");
  return shell;
}

/** A part of what there is to see. `select` gives the same object as long as nothing in it changed. */
export function useView<T>(select: (shown: Shown) => T): T {
  const { store } = useShell();
  return useSyncExternalStore(store.subscribe, () => select(store.read()));
}

/** Tells what a machine is called. */
export function useNames(): (id: string) => string {
  const machines = useView(({ machines }) => machines);
  return (id) => machines.find((machine) => machine.id === id)?.name ?? "another machine";
}
