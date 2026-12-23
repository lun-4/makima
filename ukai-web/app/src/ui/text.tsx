// Text that somebody else wrote: models, tools, plugins, repositories. It only ever becomes text
// nodes and the elements made here, never HTML, and a link leads nowhere but to the web.

import { type CSSProperties, type ReactNode, memo } from "react";
import type { InlineStyle, Line, Style } from "../generated/makima.ts";
import look from "../generated/look.json" with { type: "json" };

const NAMED = look.styles as unknown as Record<string, InlineStyle>;

function rgb(color: number[]): string {
  return `rgb(${color.join(" ")})`;
}

export function css(style: Style | undefined): CSSProperties | undefined {
  if (!style || style === "default") return undefined;
  const of = "named" in style ? (NAMED[style.named] ?? hexOf(style.named)) : style.inline;
  if (!of) return undefined;
  const [fg, bg] = of.reversed ? [of.bg ?? look.background, of.fg ?? look.foreground] : [of.fg, of.bg];
  return {
    ...(fg && { color: rgb(fg) }),
    ...(bg && { backgroundColor: rgb(bg) }),
    ...(of.bold && { fontWeight: 700 }),
    ...(of.italic && { fontStyle: "italic" }),
    ...(of.dim && { opacity: 0.7 }),
    ...((of.underline || of.strikethrough) && {
      textDecoration: [of.underline && "underline", of.strikethrough && "line-through"]
        .filter(Boolean)
        .join(" "),
    }),
  };
}

/** Plugins may name a colour as `#rrggbb`. */
function hexOf(name: string): InlineStyle | undefined {
  const parts = /^#([0-9a-f]{2})([0-9a-f]{2})([0-9a-f]{2})$/i.exec(name)?.slice(1);
  const [r, g, b] = parts?.map((part) => Number.parseInt(part, 16)) ?? [];
  return r === undefined || g === undefined || b === undefined ? undefined : { fg: [r, g, b] };
}

export const Styled = memo(function Styled({ line }: { line: Line }) {
  return line.spans.map((span, index) => (
    <span key={index} style={css(span.style)}>
      {span.text}
    </span>
  ));
});

/** The address if it is one of the web, and nothing for `javascript:` and the like. */
export function webAddress(text: string): string | undefined {
  try {
    const url = new URL(text);
    return url.protocol === "https:" || url.protocol === "http:" ? url.href : undefined;
  } catch {
    return undefined;
  }
}

function Link({ to, children }: { to: string; children: ReactNode }) {
  const address = webAddress(to);
  if (!address) return <>{children}</>;
  return (
    <a href={address} target="_blank" rel="noopener noreferrer" title={address}>
      {children}
    </a>
  );
}

/** What stands between two marks is limited, or text full of marks would take forever. */
const INLINE =
  /(`+)([^`]|[^`][\s\S]{0,4000}?[^`])\1(?!`)|\*\*(?=\S)([\s\S]{1,2000}?)\*\*|~~(?=\S)([\s\S]{1,2000}?)~~|(?<![\w*])\*(?=[^\s*])([\s\S]{0,2000}?[^\s*])\*(?!\*)|(?<!\w)_(?=[^\s_])([\s\S]{0,2000}?[^\s_])_(?!\w)|\[([^\]\n]{1,1000})\]\(([^)\s]{1,2000})\)|(https?:\/\/[^\s<>"'`)\]]{1,2000})/g;

function inline(text: string): ReactNode[] {
  const parts: ReactNode[] = [];
  let from = 0;
  for (const found of text.matchAll(INLINE)) {
    if (found.index > from) parts.push(text.slice(from, found.index));
    const [whole, , code, bold, struck, italic, slanted, label, target, bare] = found;
    const key = found.index;
    if (code !== undefined) parts.push(<code key={key}>{code}</code>);
    else if (bold !== undefined) parts.push(<strong key={key}>{inline(bold)}</strong>);
    else if (struck !== undefined) parts.push(<del key={key}>{inline(struck)}</del>);
    else if (italic !== undefined || slanted !== undefined) {
      parts.push(<em key={key}>{inline(italic ?? slanted ?? "")}</em>);
    } else if (label !== undefined && target !== undefined) {
      parts.push(
        <Link key={key} to={target}>
          {label}
        </Link>,
      );
    } else if (bare !== undefined) {
      parts.push(
        <Link key={key} to={bare}>
          {bare}
        </Link>,
      );
    }
    from = found.index + whole.length;
  }
  if (from < text.length) parts.push(text.slice(from));
  return parts;
}

const FENCE = /^(\s*)(`{3,}|~{3,})\s*(\S*)/;
const HEADING = /^(#{1,6})\s+(.*?)\s*#*$/;
const BULLET = /^(\s*)([-*+]|\d{1,9}[.)])\s+(.*)$/;
const RULE = /^\s*([-*_])(\s*\1){2,}\s*$/;
const TABLE_RULE = /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/;

function cells(row: string): string[] {
  const inner = row.trim().replace(/^\|/, "").replace(/\|$/, "");
  return inner.split(/(?<!\\)\|/).map((cell) => cell.trim().replaceAll("\\|", "|"));
}

/** Quotes and lists inside each other beyond this are plain text. */
const DEEPEST = 8;

function blocks(lines: string[], depth = 0): ReactNode[] {
  if (depth > DEEPEST) return [lines.join("\n")];
  const out: ReactNode[] = [];
  let at = 0;
  const line = () => lines[at] ?? "";
  while (at < lines.length) {
    const key = at;
    const fence = FENCE.exec(line());
    if (fence) {
      const [, indent = "", mark = "```"] = fence;
      const code: string[] = [];
      at += 1;
      while (at < lines.length && !line().trimStart().startsWith(mark)) {
        code.push(line().startsWith(indent) ? line().slice(indent.length) : line());
        at += 1;
      }
      at += 1;
      out.push(
        <pre key={key}>
          <code>{code.join("\n")}</code>
        </pre>,
      );
      continue;
    }
    if (!line().trim()) {
      at += 1;
      continue;
    }
    const heading = HEADING.exec(line());
    if (heading) {
      const [, marks = "#", text = ""] = heading;
      out.push(
        <div key={key} role="heading" aria-level={marks.length} className="heading">
          {inline(text)}
        </div>,
      );
      at += 1;
      continue;
    }
    if (RULE.test(line())) {
      out.push(<hr key={key} />);
      at += 1;
      continue;
    }
    if (line().includes("|") && TABLE_RULE.test(lines[at + 1] ?? "")) {
      const head = cells(line());
      const rows: string[][] = [];
      at += 2;
      while (at < lines.length && line().includes("|")) {
        rows.push(cells(line()));
        at += 1;
      }
      out.push(
        <div key={key} className="table">
          <table>
            <thead>
              <tr>
                {head.map((cell, index) => (
                  <th key={index}>{inline(cell)}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, index) => (
                <tr key={index}>
                  {row.map((cell, column) => (
                    <td key={column}>{inline(cell)}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>,
      );
      continue;
    }
    if (/^\s*>/.test(line())) {
      const quoted: string[] = [];
      while (at < lines.length && /^\s*>/.test(line())) {
        quoted.push(line().replace(/^\s*> ?/, ""));
        at += 1;
      }
      out.push(<blockquote key={key}>{blocks(quoted, depth + 1)}</blockquote>);
      continue;
    }
    const bullet = BULLET.exec(line());
    if (bullet) {
      const indent = bullet[1]?.length ?? 0;
      const ordered = /\d/.test(bullet[2] ?? "");
      const items: string[][] = [];
      while (at < lines.length) {
        const next = BULLET.exec(line());
        if (next && (next[1]?.length ?? 0) <= indent) {
          if ((next[1]?.length ?? 0) < indent || /\d/.test(next[2] ?? "") !== ordered) break;
          items.push([next[3] ?? ""]);
        } else if (line().trim() && !/^\s/.test(line())) {
          break;
        } else if (!line().trim() && !/^\s+\S/.test(lines[at + 1] ?? "")) {
          if (!BULLET.test(lines[at + 1] ?? "")) break;
        } else {
          items.at(-1)?.push(line().replace(new RegExp(`^\\s{0,${indent + 2}}`), ""));
        }
        at += 1;
      }
      const inner = items.map((item, index) => <li key={index}>{blocks(item, depth + 1)}</li>);
      const first = Number.parseInt(bullet[2] ?? "1", 10);
      out.push(
        ordered ? (
          <ol key={key} start={first}>
            {inner}
          </ol>
        ) : (
          <ul key={key}>{inner}</ul>
        ),
      );
      continue;
    }
    const paragraph: string[] = [];
    const ends = () =>
      !line().trim() ||
      FENCE.test(line()) ||
      HEADING.test(line()) ||
      /^\s*>/.test(line()) ||
      (paragraph.length > 0 && BULLET.test(line()));
    while (at < lines.length && !ends()) {
      paragraph.push(line());
      at += 1;
    }
    out.push(<p key={key}>{inline(paragraph.join("\n"))}</p>);
  }
  return out;
}

export const Markdown = memo(function Markdown({ text }: { text: string }) {
  return <div className="markdown">{blocks(text.replaceAll("\r\n", "\n").split("\n"))}</div>;
});
