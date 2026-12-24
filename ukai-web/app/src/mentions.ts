/** A whole mention with a blank after it. It starts a word, as `ukai-protocol/src/mentions.rs` has it. */
const MENTION = /(?<!\S)@(?:project|node):(?:"[^"]+"|[^\s"]\S*)\s/;

/** The first mention in a text, which leaves it and becomes a choice. */
export function mentionIn(text: string): string | undefined {
  return MENTION.exec(text)?.[0];
}
