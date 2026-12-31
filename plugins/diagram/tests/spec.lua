local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has
local mermaid = require("mermaid")

local WIDTH = 100

local function picture(source, width)
  local drawn, err = mermaid.draw(source, width or WIDTH)
  if not drawn then
    return nil, err
  end
  local lines = {}
  for index, spans in ipairs(drawn:spans()) do
    local line = ""
    for _, span in ipairs(spans) do
      line = line .. span[1]
    end
    lines[index] = line:gsub("%s+$", "")
  end
  return table.concat(lines, "\n")
end

local function draws(name, source, expected)
  case(name, function()
    eq(picture(source), expected:gsub("^\n", ""):gsub("\n$", ""), "")
  end)
end

draws(
  "a_decision_and_a_loop",
  [==[
flowchart TD
  A[Start] --> B{Is it working?}
  B -->|yes| C[Ship it]
  B -->|no| D[Debug]
  D --> B
  C --> E([Done])]==],
  [==[
       ┌───────┐
       │ Start │
       └───┬───┘
           │
           │
           ▼
   ╱────────────────╲
   │ Is it working? │
   ╲───────┬────────╱
           │   ▲
        ┌──┴┐  └┐
       yes  no  │
     ┌──┘   └───┼─┐
     │          └─┼──┐
     ▼            ▼  │
┌─────────┐   ┌──────┴┐
│ Ship it │   │ Debug │
└────┬────┘   └───────┘
     │
     │
     ▼
  ╭──────╮
  │ Done │
  ╰──────╯
]==]
)

draws(
  "a_fork_and_a_join",
  [==[
graph LR
  Client --> GW[API gateway]
  GW --> Auth(Auth service)
  GW --> Orders
  GW --> Users
  Orders --> DB[(Postgres)]
  Users --> DB
  Auth -.-> Cache[(Redis)]]==],
  [==[
                                ╭──────────────╮     ╭───────╮
                             ┌─▶│ Auth service ├┈┈┈┈▶│ Redis │
                             │  ╰──────────────╯     ╰───────╯
                             │
┌────────┐   ┌─────────────┐ │     ┌────────┐
│ Client ├──▶│ API gateway ├─┼────▶│ Orders ├────┐
└────────┘   └─────────────┘ │     └────────┘    │  ╭──────────╮
                             │                   ├─▶│ Postgres │
                             │     ┌───────┐     │  ╰──────────╯
                             └────▶│ Users ├─────┘
                                   └───────┘
]==]
)

draws(
  "arrows_that_pass_layers_pass_boxes",
  [==[
flowchart TD
  A --> B --> C
  A --> C]==],
  [==[
  ┌───┐
  │ A │
  └─┬─┘
  ┌─┴──┐
  ▼    │
┌───┐  │
│ B │  │
└─┬─┘  │
  └──┬─┘
     ▼
   ┌───┐
   │ C │
   └───┘
]==]
)

draws(
  "text_with_markup",
  [==[
graph TD
  X[Poll] -->|again| X
  X --> Y["Label with [brackets]<br/>and &amp; two lines"]]==],
  [==[
       ┌─────────┐
       │  Poll   │
       │ ↻ again │
       └────┬────┘
            ▼
┌───────────────────────┐
│ Label with [brackets] │
│    and & two lines    │
└───────────────────────┘
]==]
)

draws(
  "a_sequence",
  [==[
sequenceDiagram
  participant U as User
  participant A as Agent
  participant T as Tool
  U->>A: change the file
  loop until it passes
    A->>T: write
    T-->>A: ok
    A->>A: think about it
  end
  Note over A,T: the check runs beside the turn
  A--xU: failed
  Note right of U: 日本語]==],
  [==[
┌──────┐          ┌───────┐             ┌──────┐
│ User │          │ Agent │             │ Tool │
└──────┘          └───────┘             └──────┘
   ┊ change the file  ┊                    ┊
   ├─────────────────▶┊                    ┊
╌╌ loop until it passes ╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌
   ┊                  ┊       write        ┊
   ┊                  ├───────────────────▶┊
   ┊                  ┊         ok         ┊
   ┊                  ┊◀┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┤
   ┊                  ├───┐                ┊
   ┊                  ┊   │ think about it ┊
   ┊                  ┊◀──┘                ┊
╌╌ end ╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌
   ┊            ┌────────────────────────────────┐
   ┊            │ the check runs beside the turn │
   ┊            └────────────────────────────────┘
   ┊      failed      ┊                    ┊
   ┊x┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┤                    ┊
   ┊ ┌────────┐       ┊                    ┊
   ┊ │ 日本語 │       ┊                    ┊
   ┊ └────────┘       ┊                    ┊
   ┊                  ┊                    ┊
]==]
)

case("a_wide_chart_runs_down_instead", function()
  local source = "graph LR\n" .. "a[first station] --> b[second station] --> c[third station]"
  eq(picture(source):find("▼", 1, true), nil)
  has(picture(source, 40), "▼")
end)

case("every_way_to_write_an_arrow_leads_somewhere", function()
  for _, arrow in ipairs({
    "-->",
    "---->",
    "---",
    "-.->",
    "==>",
    "<-->",
    "--x",
    "--o",
    "-- text -->",
    "-. text .->",
    "== text ==>",
    "-->|text|",
    '-->|"text"|',
  }) do
    local drawn = picture("flowchart TD\nsome-id[One]:::hot " .. arrow .. " b2(Two); b2 --> c")
    has(drawn, "One", arrow)
    has(drawn, "Two", arrow)
    has(drawn, " c ", arrow)
    eq(drawn:find("text", 1, true) ~= nil, arrow:find("text", 1, true) ~= nil, arrow)
    eq(select(2, drawn:gsub("[┌╭]", "")) > 0, true)
  end
end)

case("what_only_changes_the_looks_is_left_out", function()
  local drawn = picture([[
---
title: x
---
%%{init: {}}%%
flowchart TD
  classDef hot fill:#f00
  subgraph group [A group]
    direction LR
    a --> b
  end
  style a fill:#000
  c --> group]])
  eq(drawn:find("hot", 1, true), nil)
  eq(drawn:find("direction", 1, true), nil)
  has(drawn, "A group")
end)

case("other_diagrams_say_so", function()
  local drawn, err = picture("gantt\n title x")
  eq(drawn, nil)
  has(err, "only flowcharts and sequence diagrams")
  eq((picture("")), nil)
  eq((picture("flowchart TD")), nil)
  eq((picture("sequenceDiagram")), nil)
end)

case("closed_mermaid_blocks_are_found", function()
  local sources = mermaid.find(
    "text\n```mermaid\ngraph TD\r\na\n```\n~~~ Mermaid\n```\nb\n~~~\n```lua\nx\n```\n```mermaid\nstill streaming"
  )
  eq(#sources, 2)
  eq(sources[1], "graph TD\na")
  eq(sources[2], "```\nb")
end)

case("a_large_chart_does_not_block_the_plugins", function()
  local lines = { "flowchart TD" }
  for i = 1, 75 do
    lines[#lines + 1] = "n" .. i .. " --> n" .. i + 1
    lines[#lines + 1] = "n" .. i * 7 % 76 + 1 .. " -->|t| n" .. i * 31 % 76 + 1
  end
  local started = os.clock()
  assert(picture(table.concat(lines, "\n")))
  assert(os.clock() - started < 10, "took " .. os.clock() - started .. "s")
end)

case("a_chart_that_is_too_large_is_not_drawn", function()
  local lines = { "flowchart TD" }
  for i = 1, 200 do
    lines[#lines + 1] = "n" .. i .. " --> n" .. i + 1
  end
  local _, err = picture(table.concat(lines, "\n"))
  has(err, "too large")
end)
