// Whether an Escape in the message field is one of its own. A menu, a dialog or a window that
// it closed gives the focus back to the field, and a key that is held comes again.

/** As ukai-core waits (asks-10). */
const MOMENT_MS = 450;

let last = -MOMENT_MS;
let isAgain = false;

function hear(event: KeyboardEvent): void {
  if (event.key !== "Escape") return;
  isAgain = event.repeat || event.timeStamp - last < MOMENT_MS;
  last = event.timeStamp;
}

// Before anything else hears of the key.
addEventListener("keydown", hear, true);

export function isEscapeOfItsOwn(): boolean {
  return !isAgain;
}
