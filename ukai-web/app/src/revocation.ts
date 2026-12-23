// What the user decides about the others when a machine is revoked.

import type { RevocationImpact } from "./generated/ukai.ts";

const LET_IN = "in ";
const OUT = "out ";

export type Fate = { key: string; label: string; on: boolean };

export class Fates {
  #named: (id: string) => string;
  #shown: Fate[] = [];
  /** Whom the user lets back in. It holds while a machine is no question for a moment. */
  #back = new Set<string>();
  #turn = 0;

  constructor(named: (id: string) => string) {
    this.#named = named;
  }

  /** The machines that stay although the one that let them in goes. */
  kept(checked: string[]): string[] {
    return idsOf(checked, LET_IN);
  }

  /** What there is to decide, after the user checked `checked` of what is on screen. */
  async next(checked: string[], impactOf: (kept: string[], declined: string[]) => Promise<RevocationImpact>): Promise<Fate[]> {
    this.#remember(checked);
    const mine = ++this.#turn;
    const kept = this.kept(checked);
    const { introduced, revoked } = await impactOf(kept, [...this.#back]);
    const fates = [
      ...introduced.map((id) => ({ key: LET_IN + id, label: `Keep ${this.#named(id)}`, on: kept.includes(id) })),
      ...revoked.map((id) => ({ key: OUT + id, label: `Keep ${this.#named(id)} out`, on: !this.#back.has(id) })),
    ];
    // Only the newest answer gets on the screen.
    if (mine === this.#turn) this.#shown = fates;
    return fates;
  }

  /** Whether the machine let others in. */
  get introduces(): boolean {
    return this.#shown.some(({ key }) => key.startsWith(LET_IN));
  }

  /** The revocations that are taken back. */
  declined(checked: string[]): string[] {
    this.#remember(checked);
    return this.#out().filter((id) => this.#back.has(id));
  }

  #out(): string[] {
    return idsOf(this.#shown.map(({ key }) => key), OUT);
  }

  #remember(checked: string[]): void {
    for (const id of this.#out()) {
      if (checked.includes(OUT + id)) this.#back.delete(id);
      else this.#back.add(id);
    }
  }
}

function idsOf(keys: string[], kind: string): string[] {
  return keys.flatMap((key) => (key.startsWith(kind) ? [key.slice(kind.length)] : []));
}
