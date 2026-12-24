/** A whole mention with a blank after it. It starts a word, as `ukai-protocol/src/mentions.rs` has it. */
const MENTION = /(?<!\S)@(?:project|node):(?:"[^"]+"|[^\s"]\S*)\s/;

/** The first mention in a text, which leaves it and becomes a choice. */
export function mentionIn(text: string): string | undefined {
  return MENTION.exec(text)?.[0];
}

/** A file that is being named, up to the caret. A quote that is still open keeps blanks in it. */
const FILE = /(?<!\S)@(?:(["'])((?:\\.|(?!\1)[^\\\n])*)|((?!["'])\S*))$/;
/** What the worker takes for the end of a sentence and not of a path. */
const NEEDS_QUOTES = /\s|[,.!?)\]}"'\uff0c\uff0e\u3002\uff01\uff1f\uff09\uff3d\uff5d\uff02\uff07]$/;

const isEscaped = (letter: string, quote: string) => letter === quote || letter === "\\";

/** The path that is being typed after an `@`, and where that `@` is. */
export function fileIn(before: string): { path: string; at: number } | undefined {
  const found = FILE.exec(before);
  if (!found) return undefined;
  const [, quote, quoted = "", bare = ""] = found;
  if (!quote) return { path: bare, at: found.index };
  const path = quoted.replace(/\\(.)/g, (kept, letter) => (isEscaped(letter, quote) ? letter : kept));
  return { path, at: found.index };
}

/** Names a file as the terminal client does. The quote of a folder stays open for what is in it. */
export function fileMention(path: string, isFolder: boolean): string {
  if (!NEEDS_QUOTES.test(path)) return `@${path}`;
  const quote = path.includes('"') && !path.includes("'") ? "'" : '"';
  const escaped = path.replace(/["'\\]/g, (letter) => (isEscaped(letter, quote) ? `\\${letter}` : letter));
  return `@${quote}${escaped}${isFolder ? "" : quote}`;
}
