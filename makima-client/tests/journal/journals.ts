// Reads journals with the code that the page had, for `journals.rs`. From stdin comes a list of journals, each
// a list of records, and to stdout goes what each of them shows.

import { readFileSync, writeSync } from "node:fs";
import { type Item, Journal, type JournalRecord } from "./page_journal.ts";

const STDIN = 0;
const STDOUT = 1;

function shown(item: Item): unknown[] {
  switch (item.kind) {
    case "user":
      return [item.kind, item.text, item.pictures.map(({ type, data }) => [type, data])];
    case "tool":
      return [item.kind, item.id, item.name, item.input];
    case "note":
    case "system_note":
      return [item.kind, item.text];
    default:
      return [item.kind, item.text, item.generation ?? null];
  }
}

function read(records: JournalRecord[]): unknown {
  const journal = new Journal();
  for (const record of records) journal.apply(record);
  return {
    root: journal.root ?? null,
    title: journal.title,
    agents: journal.agents().map((agent) => ({
      agent,
      name: journal.labels.get(agent) ?? "",
      items: journal.items(agent).map(shown),
    })),
    messages: journal.messages(journal.root),
    newest: journal.messages(journal.root, 2),
    usage: journal.usage(),
    results: Object.fromEntries(
      [...journal.results].map(([call, { content, is_error }]) => [call, [content, is_error]]),
    ),
  };
}

const journals: JournalRecord[][] = JSON.parse(readFileSync(STDIN, "utf8"));
let text = Buffer.from(JSON.stringify(journals.map(read)));
while (text.length) text = text.subarray(writeSync(STDOUT, text));
