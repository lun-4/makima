local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has
local breakdown = require("breakdown")
local context_view = require("context_view")

local WIDTH = 60

local function text(value)
  return { type = "text", text = value }
end

local function tokens(count)
  return string.rep("x", count * 4)
end

local HISTORY = {
  { role = "user", content = { text(tokens(100)), { type = "image", source = { data = "" } } } },
  {
    role = "assistant",
    content = {
      { type = "thinking", thinking = tokens(50) },
      text(tokens(20)),
      { type = "tool_use", id = "t1", name = "read", input = { path = "/src/a.rs", limit = 10 } },
      { type = "tool_use", id = "t2", name = "bash", input = { command = "ls\nls" } },
      { type = "tool_use", id = "t3", name = "task_wait", input = { task_id = "t-7", timeout = 30 } },
    },
  },
  {
    role = "user",
    content = {
      { type = "tool_result", tool_use_id = "t1", content = tokens(3000) },
      { type = "tool_result", tool_use_id = "t2", content = tokens(10) },
      { type = "tool_result", tool_use_id = "t3", content = tokens(5) },
      { type = "tool_result", tool_use_id = "gone", content = tokens(1) },
    },
  },
}

local function by_label(parts)
  local labels = {}
  for _, part in ipairs(parts) do
    labels[part.label] = part.tokens
  end
  return labels
end

local function shown(rows)
  local lines = {}
  for index, row in ipairs(rows) do
    local line = ""
    for _, span in ipairs(row) do
      line = line .. span[1]
    end
    lines[index] = line
  end
  return table.concat(lines, "\n"), lines
end

case("parts_are_split_by_what_put_them_there", function()
  local parts, largest = breakdown.of(HISTORY, 10000)
  local labels = by_label(parts)
  eq(labels["Your messages"], 100)
  eq(labels["Thinking"], 50)
  eq(labels["Replies"], 20)
  eq(labels["Results of read"], 3000)
  eq(labels["Results of bash"], 10)
  eq(labels["Images"], 1500)
  local sum = 0
  for _, part in ipairs(parts) do
    sum = sum + part.tokens
  end
  eq(sum, 10000, "the rest is what every request begins with")
  eq(parts[1].label, breakdown.FIXED)
  eq(largest[1].summary, "/src/a.rs")
  eq(largest[2].summary, "ls")
  eq(largest[3].tool, "task_wait")
  eq(largest[3].summary, "task_id t-7", "a call without a telling field is named by its first value")
  eq(largest[4].summary, "", "a call that is gone from the history")
end)

case("an_estimate_over_the_count_leaves_no_rest", function()
  eq(by_label(breakdown.of(HISTORY, 5))[breakdown.FIXED], nil)
  eq(by_label(breakdown.of(HISTORY, 0))[breakdown.FIXED], nil)
end)

case("rows_fit_and_the_bar_is_as_wide_as_they_are", function()
  local parts, largest = breakdown.of(HISTORY, 10000)
  local screen, lines = shown(context_view.rows({ size = 10000, window = 200000 }, parts, largest, WIDTH))
  has(screen, "~10k of 200k tokens, 5%")
  has(screen, "Results of read")
  has(screen, "Largest tool results")
  eq(makima.ui.display_width(lines[4]), WIDTH - 2, "the bar ends one padding before the edge")
  for _, line in ipairs(lines) do
    assert(makima.ui.display_width(line) <= WIDTH, line)
  end
end)

case("the_share_of_the_window_is_rounded_down_as_in_the_status_bar", function()
  local screen = shown(context_view.rows({ size = 8900, window = 196600 }, {}, {}, WIDTH))
  has(screen, "~8.9k of 197k tokens, 4%")
end)

case("a_model_without_a_known_window_has_no_share_of_it", function()
  local screen = shown(context_view.rows({ size = 10000, window = 0 }, breakdown.of(HISTORY, 10000), {}, WIDTH))
  has(screen, "~10k tokens")
  eq(screen:find(" of 0", 1, true), nil)
end)

case("a_measured_size_is_still_shown_as_an_estimate", function()
  local screen = shown(context_view.rows({ size = 40000, window = 100000 }, {}, {}, WIDTH))
  has(screen, "~40k of 100k tokens, 40%")
  eq(screen:find("Nothing was sent yet", 1, true), nil)
end)

case("the_bar_fills_as_far_as_the_header_when_the_parts_are_overestimated", function()
  local parts = { { label = "Results of read", tokens = 45000 }, { label = "Replies", tokens = 15000 } }
  local rows = context_view.rows({ size = 40000, window = 100000 }, parts, {}, WIDTH)
  local screen, lines = shown(rows)
  has(screen, "40%")
  local bar_width = WIDTH - 4
  local _, used = lines[4]:gsub("█", "")
  eq(used, math.floor(bar_width * 0.4 + 0.5))
  eq(makima.ui.display_width(rows[4][2][1]), math.floor(bar_width * 0.3 + 0.5), "each part keeps its share")
end)

case("before_the_first_request_only_an_estimate_shows", function()
  local screen = shown(context_view.rows({ size = 0, window = 200000 }, {}, {}, 90))
  has(screen, "~0 of 200k")
  has(screen, "Nothing was sent yet")
end)
