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

-- Far more than any of the charts above takes, and far less than a pattern that
-- backtracks or a table for each cell of a huge canvas would.
local QUICK_SECS = 1
local TOO_LARGE = "too large"
local UNREADABLE = "cannot be drawn"

local function quickly(name, fn)
  case(name, function()
    local started = os.clock()
    fn()
    local took = os.clock() - started
    assert(took < QUICK_SECS, "took " .. took .. "s")
  end)
end

local function too_large(source)
  local drawn, err = picture(source)
  eq(drawn, nil)
  has(err, TOO_LARGE)
end

local function unreadable(source)
  local drawn, err = picture(source)
  eq(drawn, nil)
  has(err, UNREADABLE)
end

quickly("spaces_around_a_participant_without_alias_are_read_at_once", function()
  local spaces = string.rep(" ", 20000)
  local drawn = picture("sequenceDiagram\nparticipant" .. spaces .. "Alice" .. spaces .. "\nAlice->>Bob: hi")
  has(drawn, "│ Alice │")
  has(drawn, "│ Bob │")
  has(picture("sequenceDiagram\nparticipant A" .. spaces .. "as" .. spaces .. "Alias"), "│ Alias │")
  has(picture("sequenceDiagram\nparticipant A as\nA->>B: x"), "│ A as │")
end)

quickly("spaces_in_a_note_without_text_are_read_at_once", function()
  local spaces = string.rep(" ", 20000)
  unreadable("sequenceDiagram\nA->>B: x\nNote over" .. spaces .. "A" .. spaces .. "B\nNote right of A:  here")
end)

quickly("spaces_after_the_text_of_an_arrow_are_read_at_once", function()
  local spaces = string.rep(" ", 20000)
  unreadable("flowchart TD\nA -- " .. spaces .. "B\nA --> C")
end)

quickly("one_grouped_statement_with_too_many_edges_is_not_drawn", function()
  too_large("flowchart TD\n" .. string.rep("A & ", 999) .. "A --> " .. string.rep("B & ", 999) .. "B")
  too_large("flowchart TD\n" .. string.rep("A & ", 20000) .. "A")
end)

quickly("one_statement_with_too_many_nodes_is_not_drawn", function()
  local ids = {}
  for i = 1, 5000 do
    ids[i] = "n" .. i
  end
  too_large("flowchart TD\n" .. table.concat(ids, " --> "))
end)

quickly("one_wide_and_tall_label_is_not_drawn", function()
  local label = string.rep("x", 4000) .. string.rep("<br/>y", 2000)
  too_large("sequenceDiagram\nA->>B: hi\nNote over A: " .. label)
  too_large("sequenceDiagram\nparticipant A as " .. label)
  too_large('flowchart TD\nA["' .. label .. '"] --> B')
end)

quickly("a_diagram_of_only_declarations_is_bounded_too", function()
  local lines = { "sequenceDiagram" }
  for i = 1, 5000 do
    lines[#lines + 1] = "participant P" .. i
  end
  too_large(table.concat(lines, "\n"))
  has(picture("sequenceDiagram\nparticipant A\nactor B"), "│ B │")
end)

quickly("a_wide_self_message_or_frame_is_not_drawn", function()
  local text = string.rep("x", 1500)
  too_large("sequenceDiagram\nA->>A: " .. text)
  too_large("sequenceDiagram\nloop " .. text .. "\nA->>B: x\nend")
end)

quickly("a_huge_source_is_not_read", function()
  too_large("flowchart TD\n" .. string.rep("A --> B\n", 20000))
end)

case("statements_can_follow_the_first_line", function()
  eq(picture("graph LR; A --> B;"), picture("graph LR\nA --> B"))
  local drawn = picture("graph TD; A --> B;\nB --> C")
  has(drawn, " A ")
  has(drawn, " B ")
  has(drawn, " C ")
  eq(picture("graph TD\nA --> B\nB --> C"), drawn)
  local _, err = picture("flowchart TD A --> B")
  has(err, "first line")
  _, err = picture("sequenceDiagram LR\nA->>B: x")
  has(err, "first line")
end)

case("a_semicolon_in_a_text_ends_no_statement", function()
  local drawn = picture('flowchart TD\nA["Check; retry"] --> B(x; y) -->|a; b| C; C --> D')
  has(drawn, "│ Check; retry │")
  has(drawn, "│ x; y │")
  has(drawn, "a; b")
  eq(select(2, drawn:gsub("┌", "")) + select(2, drawn:gsub("╭", "")), 4, drawn)
  eq(select(2, drawn:gsub("▼", "")), 3, drawn)
end)

case("an_ampersand_before_a_semicolon_joins_nodes", function()
  local drawn = picture("flowchart TD\nA-->B&C; C-->D")
  has(drawn, " D ")
  eq(select(2, drawn:gsub("▼", "")), 3, drawn)
  drawn = picture('flowchart TD\nA["a &amp; b"] -->|x &lt; y| B')
  has(drawn, "a & b")
  has(drawn, "x < y")
end)

case("a_statement_that_cannot_be_read_is_not_drawn", function()
  for _, statement in ipairs({ "A@{ shape: rect } --> B", "A --> B C", "A -->", "A --> B; C[open" }) do
    unreadable("flowchart TD\n" .. statement)
  end
  unreadable("sequenceDiagram\nA->>B: x\nbox Aqua Group")
end)

case("directives_between_semicolons_are_left_out", function()
  eq(
    picture(
      "flowchart TD\nA --> B; style B fill:#f00; classDef hot fill:#f00,color:#fff; class A hot; "
        .. "linkStyle 0 stroke:#f00; click A callback"
    ),
    picture("flowchart TD\nA --> B")
  )
end)

case("a_semicolon_ends_a_message_as_in_mermaid", function()
  local drawn = picture("sequenceDiagram; A->>B: request; B-->>A: response;")
  eq(drawn, picture("sequenceDiagram\nA->>B: request\nB-->>A: response"))
  has(drawn, "response")
  has(picture("sequenceDiagram\nloop every; A->>B: one#59; two; end"), "one; two")
end)

case("the_data_of_a_participant_is_not_part_of_its_id", function()
  local drawn = picture('sequenceDiagram\nparticipant DB@{ "type": "database" }\nAPI->>DB: query')
  eq(drawn, picture("sequenceDiagram\nparticipant DB\nAPI->>DB: query"))
  has(picture('sequenceDiagram\nparticipant DB@{ "type": "database", "alias": "Store" }\nA->>DB: x'), "│ Store │")
  has(picture("sequenceDiagram\nparticipant DB@{ type: queue; alias: Jobs } as Store; A->>DB: x"), "│ Store │")
  unreadable("sequenceDiagram\nparticipant DB@{ type: database\nA->>DB: x")
end)

local PAN_WIDTH = 40
local WIDER = 400
local HEIGHT = 20

case("a_wider_window_shows_the_left_of_a_diagram_again", function()
  local diagram_window = require("diagram_window")
  local source = "sequenceDiagram\nparticipant A as First participant\nparticipant B as Second participant\n"
    .. "participant C as Third participant\nparticipant D as Fourth participant\nA->>D: hi"
  local events = {
    { type = "key", key = "right" },
    { type = "key", key = "right" },
    { type = "resize", width = WIDER, height = HEIGHT },
  }
  local shown
  local originals = { buf = makima.ui.buf, open_win = makima.ui.open_win }
  makima.ui.buf = function()
    return {
      set_lines = function(_, rows)
        shown = rows
      end,
      len = function()
        return #shown
      end,
    }
  end
  makima.ui.open_win = function()
    return {
      width = PAN_WIDTH,
      height = HEIGHT,
      set_cursor = function() end,
      recv = function()
        return table.remove(events, 1)
      end,
      close = function() end,
    }
  end
  local ok, err = pcall(diagram_window.show, { source })
  makima.ui.buf, makima.ui.open_win = originals.buf, originals.open_win
  assert(ok, tostring(err))
  local first = ""
  for _, span in ipairs(shown[2]) do
    first = first .. span[1]
  end
  eq(first:find("^  ┌"), 1)
end)
