local th = require("makima.test_helpers")
local helpers = require("tests.support.helpers")
local indexer = require("indexer")
local case = th.case
local has = helpers.has

local function idx_ext(source, ext)
  return helpers.idx(source, indexer.EXT_TO_LANG[ext])
end

case("tsx_indexes_declarations_around_jsx", function()
  local src = [==[import { useState } from 'react';

export interface Props {
    title: string;
}

export const Icon = <Svg path={<Path d={d} />} />;

export const Card = ({ title }: Props) => <div className="card">{title}</div>;

export class Widget {
    render(): Element { return <div />; }
}

export function App({ title }: Props) {
    const [n] = useState(0);
    return <main>{title}{n}</main>;
}
]==]
  has(idx_ext(src, "tsx"), {
    "{ useState } from 'react'",
    "export interface Props",
    "title: string",
    "export Icon = <Svg path={<Path d={d} />} />",
    "export Card = ({ title }: Props) => <div",
    "export Widget",
    "render(): Element",
    "export App({ title }: Props)",
  })
end)

case("tsx_javascript_extensions_accept_jsx", function()
  for _, ext in ipairs({ "jsx", "js", "mjs", "cjs" }) do
    has(idx_ext("export const Icon = <Svg path={<Path d={d} />} />;", ext), { "export Icon = <Svg" })
  end
end)

case("tsx_grammar_is_not_used_for_ts", function()
  has(idx_ext("export const id = <UserId>raw;", "ts"), { "export id = <UserId>raw" })
end)
