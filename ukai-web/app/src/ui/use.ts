import { createContext, useContext, useEffect, useState, useSyncExternalStore } from "react";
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

/** The address of a picture once `load` has it, for as long as it is shown. `of` says which one it is. */
export function usePicture(load: () => Promise<Blob | undefined>, of: unknown[]): string | undefined {
  const [url, setUrl] = useState<string>();
  useEffect(() => {
    let made: string | undefined;
    let isGone = false;
    const show = async () => {
      const blob = await load();
      if (!blob || isGone) return;
      made = URL.createObjectURL(blob);
      setUrl(made);
    };
    show().catch(() => {});
    return () => {
      isGone = true;
      if (made) URL.revokeObjectURL(made);
    };
  }, of);
  return url;
}

/** Tells what a machine is called. */
export function useNames(): (id: string) => string {
  const machines = useView(({ machines }) => machines);
  return (id) => machines.find((machine) => machine.id === id)?.name ?? "another machine";
}
