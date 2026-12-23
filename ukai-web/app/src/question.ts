// What the `question` tool asks. A plugin may have written it, so nothing about its shape is sure.
// It is read as the terminal client does.

export type Asked = {
  question: string;
  many: boolean;
  options: { label: string; description?: string }[];
};

type Fields = Record<string, unknown>;

function fieldsOf(value: unknown): Fields {
  return typeof value === "object" && value !== null ? (value as Fields) : {};
}

function text(value: unknown): string {
  return typeof value === "string" ? value : "";
}

export function questionsOf(asked: unknown): Asked[] {
  if (!Array.isArray(asked)) return [];
  return asked.map(fieldsOf).map(({ question, multiSelect, multiple, options }) => ({
    question: text(question),
    many: multiSelect === true || multiple === true,
    options: (Array.isArray(options) ? options : []).map(fieldsOf).flatMap(({ label, description }) => {
      if (typeof label !== "string") return [];
      return [{ label, ...(text(description) && { description: text(description) }) }];
    }),
  }));
}
