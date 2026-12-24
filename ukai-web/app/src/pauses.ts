const WAITS_MS = [250, 500, 1000, 2000, 3000];

/** The time between tries to connect. It gets longer until one worked. */
export class Pauses {
  /** Ends the pause at once. */
  wake: () => void = () => {};
  #tries = 0;

  worked(): void {
    this.#tries = 0;
  }

  next(): Promise<void> {
    const wait = WAITS_MS[Math.min(this.#tries++, WAITS_MS.length - 1)];
    return new Promise((done) => {
      this.wake = done;
      setTimeout(done, wait);
    });
  }
}
