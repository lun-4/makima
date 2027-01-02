local ToolView = require("makima.tool_view")

local failures = {}

local function case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    table.insert(failures, name .. ": " .. tostring(err))
  end
end

local function eq(actual, expected, msg)
  if actual ~= expected then
    error((msg or "") .. "\nexpected: " .. tostring(expected) .. "\n  actual: " .. tostring(actual))
  end
end

-- Mock buf that keeps the last rendered lines and the click handler.
local function mock_buf()
  local b = { lines = nil }
  function b:set_lines(lines)
    self.lines = lines
  end
  function b:on(event, handler)
    assert(event == "click")
    self.on_click = handler
  end
  function b:click()
    self.on_click({ row = 1 })
  end
  return b
end

case("truncate_within_limits_unchanged", function()
  eq(makima.text.truncate_file("hello", 100, 1000, nil), "hello")
  eq(makima.text.truncate_file("a\nb\nc", 3, 1000, nil), "a\nb\nc")
  eq(makima.text.truncate_file("", 100, 1000, nil), "")
end)

case("truncate_exceeds_line_limit", function()
  local result = makima.text.truncate_file("aaa\nbbb\nccc\nddd", 2, 1000, nil)
  assert(result:find("aaa", 1, true), "should keep first line")
  assert(result:find("bbb", 1, true), "should keep second line")
  assert(not result:find("ccc", 1, true), "should drop third line")
  assert(result:find("%[file truncated%]"), "should have truncation marker")
end)

case("truncate_exceeds_byte_limit", function()
  local text = string.rep("x", 200)
  local result = makima.text.truncate_file(text, 1000, 50, nil)
  assert(#result < #text, "should be shorter")
  assert(result:find("%[file truncated"), "should have truncation marker")
end)

case("truncate_byte_limit_mid_line", function()
  local text = "short\n" .. string.rep("x", 100)
  local result = makima.text.truncate_file(text, 1000, 20, nil)
  assert(result:find("short"), "should keep first line")
  assert(not result:find(string.rep("x", 100)), "should drop long line")
  assert(result:find("%[file truncated"), "should have truncation marker")
end)

case("truncate_trailing_newlines_counted", function()
  local result = makima.text.truncate_file("a\n\n\n\n\n", 2, 1000, nil)
  assert(result:find("%[file truncated"), "trailing newlines should count as lines")
end)

-- makima.match.fuzzy tests (mirror of the makima-lua unit tests)

case("match_fuzzy_empty_query_matches_all", function()
  local m = makima.match.fuzzy("", "hello world")
  assert(m, "empty query must match")
  eq(m.score, 0)
  eq(#m.indices, 0)
  local w = makima.match.fuzzy("   ", "hello world")
  assert(w, "whitespace query must match")
  eq(w.score, 0)
  eq(#w.indices, 0)
end)

case("match_fuzzy_no_match_returns_nil", function()
  eq(makima.match.fuzzy("xyz", "hello world"), nil)
  eq(makima.match.fuzzy("hello xyz", "hello world"), nil)
end)

case("match_fuzzy_returns_1based_codepoint_indices", function()
  local m = makima.match.fuzzy("ap", "apple")
  assert(m, "expected match")
  eq(#m.indices, 2)
  eq(m.indices[1], 1)
  eq(m.indices[2], 2)
end)

case("match_fuzzy_multi_term_order_independent", function()
  assert(makima.match.fuzzy("441 review", "review gh pr 441"), "order must not matter")
end)

case("match_fuzzy_smart_case", function()
  eq(makima.match.fuzzy("APPLE", "apple pie"), nil)
  assert(makima.match.fuzzy("apple", "Apple pie"), "lowercase query is case-insensitive")
end)

case("match_fuzzy_cjk_codepoint_indices", function()
  local m = makima.match.fuzzy("好世", "你好世界")
  assert(m, "expected CJK match")
  eq(#m.indices, 2)
  eq(m.indices[1], 2)
  eq(m.indices[2], 3)
end)

case("match_fuzzy_indices_are_codepoints_not_graphemes", function()
  local m = makima.match.fuzzy("a", "👍🏽abc")
  assert(m, "expected match")
  eq(#m.indices, 1)
  eq(m.indices[1], 3, "codepoint position, not grapheme position")
end)

case("match_fuzzy_contiguous_beats_scattered", function()
  local tight = makima.match.fuzzy("app", "apple")
  local loose = makima.match.fuzzy("app", "axpyp")
  assert(tight and loose, "both must match")
  assert(tight.score > loose.score, "contiguous should score higher")
end)

case("match_fuzzy_repeated_terms_dedup_indices", function()
  local m = makima.match.fuzzy("a a", "banana")
  assert(m, "expected match")
  eq(#m.indices, 1)
  eq(m.indices[1], 2)
end)

case("match_fuzzy_non_string_args_error", function()
  local ok, err = pcall(makima.match.fuzzy, 123, "hello")
  assert(not ok, "number query should error")
  assert(
    tostring(err):find("match.fuzzy: query: expected string, got integer", 1, true),
    "error names the query arg: " .. tostring(err)
  )
  local ok2, err2 = pcall(makima.match.fuzzy, "hello", {})
  assert(not ok2, "table text should error")
  assert(
    tostring(err2):find("match.fuzzy: text: expected string, got table", 1, true),
    "error names the text arg: " .. tostring(err2)
  )
end)

case("match_completion_default_matches_rust_contract", function()
  local m = makima.match.completion("ap", "apple")
  assert(m, "expected completion match")
  eq(m.indices[1], 1)
  eq(m.indices[2], 2)
  eq(m.ranking.quality_rank, 1)
  eq(m.ranking.boundary_rank, 0)
  eq(m.ranking.start_index, 1)
  eq(m.ranking.gap_count, 0)
  eq(m.ranking.span_length, 2)
  eq(m.ranking.unmatched_suffix, 3)
  assert(m.ranking.fuzzy_score >= 0)
end)

case("match_completion_options_and_compare", function()
  assert(makima.match.completion("APPLE", "apple", { case = "ignore" }))
  assert(makima.match.completion("APPLE", "apple", { case = "smart" }) == nil)
  assert(makima.match.completion("a", "A", { case = "respect" }) == nil)
  assert(makima.match.completion("e", "bë", { normalization = "smart" }))
  assert(makima.match.completion("e", "bë", { normalization = "never" }) == nil)

  local exact = makima.match.completion("app", "app")
  local prefix = makima.match.completion("app", "apple")
  local substring = makima.match.completion("app", "xapp")
  assert(makima.match.compare(exact, prefix) < 0)
  assert(makima.match.compare(prefix, exact) > 0)
  assert(makima.match.compare(exact, exact) == 0)
  local results = { substring, exact, prefix }
  table.sort(results, function(a, b)
    return makima.match.compare(a, b) < 0
  end)
  assert(results[1] == exact and results[2] == prefix and results[3] == substring)
end)

case("match_completion_unicode_indices_match_rust_contract", function()
  local cases = {
    { query = "好世", label = "你好世界", expected = { 2, 3 } },
    { query = "e", label = "éclair", expected = { 1 } },
    { query = "b", label = "🇺🇸ab", expected = { 4 } },
    { query = "a", label = "👍🏽abc", expected = { 3 } },
  }
  for _, c in ipairs(cases) do
    local m = makima.match.completion(c.query, c.label)
    assert(m, c.label .. " should match")
    eq(#m.indices, #c.expected, c.label .. " index count")
    for i, expected in ipairs(c.expected) do
      eq(m.indices[i], expected, c.label .. " index " .. i)
    end
  end
end)

case("match_compare_rejects_malformed_operands", function()
  local cases = {
    { 1, {}, "match.compare: left" },
    { {}, {}, "left: missing field `ranking`" },
    { { ranking = {} }, {}, "left: ranking: missing field `quality_rank`" },
    { { ranking = { quality_rank = 1 } }, {}, "left: ranking: missing field `boundary_rank`" },
    {
      {
        ranking = {
          quality_rank = 1,
          boundary_rank = 0,
          start_index = 0,
          gap_count = 0,
          span_length = 0,
          unmatched_suffix = 0,
          fuzzy_score = 0,
        },
      },
      {},
      "left: ranking.start_index",
    },
    { { score = 1, indices = {} }, {}, "left: missing field `ranking`" },
  }
  for _, c in ipairs(cases) do
    local ok, err = pcall(makima.match.compare, c[1], c[2])
    assert(not ok, "malformed operand should error")
    assert(tostring(err):find(c[3], 1, true), tostring(err))
  end
end)

-- ToolView tests

case("tool_view_tail_keeps_last_n", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  eq(#buf.lines, 4) -- 3 ring lines + 1 notice
  eq(buf.lines[1][1][1], "... (2 lines) (click to expand)")
  eq(buf.lines[2], "line3")
  eq(buf.lines[3], "line4")
  eq(buf.lines[4], "line5")
end)

case("tool_view_head_keeps_first_n", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "head" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  view:finish()
  eq(#buf.lines, 4) -- 3 ring lines + 1 notice
  eq(buf.lines[1], "line1")
  eq(buf.lines[2], "line2")
  eq(buf.lines[3], "line3")
  eq(buf.lines[4][1][1], "... (2 lines) (click to expand)")
end)

case("tool_view_header_appears_first", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 5 })
  view:set_header({ "cmd", { { "---", "dim" } } })
  view:append("output1")
  eq(buf.lines[1], "cmd")
  eq(buf.lines[2][1][1], "---")
  eq(buf.lines[3], "output1")
end)

case("tool_view_ring_wraparound", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 10 do
    view:append("line" .. i)
  end
  eq(buf.lines[1][1][1], "... (7 lines) (click to expand)")
  eq(buf.lines[2], "line8")
  eq(buf.lines[3], "line9")
  eq(buf.lines[4], "line10")
end)

case("tool_view_finish_flushes_head_skipped", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 2, keep = "head" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  eq(#buf.lines, 2, "the notice waits for finish")
  view:finish()
  eq(buf.lines[3][1][1], "... (3 lines) (click to expand)")
end)

case("tool_view_no_truncation_within_limit", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 10, keep = "tail" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  eq(#buf.lines, 5)
  eq(buf.lines[5], "line5")
end)

case("tool_view_stream_redraws_less_than_once_per_line", function()
  local appends = 1000
  local buf, redraws = mock_buf(), 0
  local set_lines = buf.set_lines
  function buf:set_lines(lines)
    redraws = redraws + 1
    set_lines(self, lines)
  end
  local run, sleep = makima.async.run, makima.async.sleep
  local scheduled = {}
  makima.async.run = function(fn)
    scheduled[#scheduled + 1] = fn
  end
  makima.async.sleep = function() end
  local ok, err = pcall(function()
    local view = ToolView.new(buf, { max_lines = 5, keep = "tail" })
    view:stream()
    for i = 1, appends do
      view:append("line " .. i)
    end
    assert(redraws < appends / 2, redraws .. " redraws for " .. appends .. " lines")
    assert(#scheduled >= 1, "a trailing redraw is scheduled")
    local before = redraws
    scheduled[#scheduled]()
    eq(redraws, before + 1, "the trailing redraw runs")
    eq(buf.lines[#buf.lines], "line " .. appends, "the trailing redraw shows the last line")
    local queued = #scheduled
    view:append("after")
    assert(#scheduled == queued + 1 or redraws > before + 1, "a later line schedules again")
    view:finish()
    eq(buf.lines[#buf.lines], "after", "finish shows the last line")
  end)
  makima.async.run, makima.async.sleep = run, sleep
  assert(ok, err)
end)

case("tool_view_toggle_expands_all_lines", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 10 do
    view:append("line" .. i)
  end
  eq(#buf.lines, 4) -- 3 visible + hidden notice
  buf:click()
  eq(#buf.lines, 10) -- 10 data lines
  eq(buf.lines[1], "line1")
  eq(buf.lines[10], "line10")
end)

case("tool_view_toggle_twice_collapses_back", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 10 do
    view:append("line" .. i)
  end
  buf:click()
  buf:click()
  eq(#buf.lines, 4)
  eq(buf.lines[1][1][1], "... (7 lines) (click to expand)")
  eq(buf.lines[2], "line8")
end)

case("tool_view_toggle_head_mode_expands", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 2, keep = "head" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  view:finish()
  eq(buf.lines[3][1][1], "... (3 lines) (click to expand)")
  view:toggle()
  eq(buf.lines[1], "line1")
  eq(buf.lines[5], "line5")
end)

case("tool_view_expand_cap_overflow_shows_omitted", function()
  local buf = mock_buf()
  local cap = 20
  local view = ToolView.new(buf, { max_lines = 2, keep = "tail", max_expand_lines = cap })
  for i = 1, cap + 5 do
    view:append("line" .. i)
  end
  view:toggle()
  eq(buf.lines[1], "line1")
  eq(buf.lines[cap], "line" .. cap)
  eq(buf.lines[cap + 1][1][1], "5 lines omitted")
end)

case("tool_view_no_collapse_link_when_within_max", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 10, keep = "tail" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  view:toggle()
  for _, line in ipairs(buf.lines) do
    if type(line) == "table" and line[1] and line[1][1] == "click to collapse" then
      error("should not show collapse link when lines <= max")
    end
  end
end)

case("tool_view_clear_resets_data_but_keeps_expanded", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 10 do
    view:append("line" .. i)
  end
  view:toggle()
  view:clear()
  eq(#buf.lines, 0)
  for i = 1, 5 do
    view:append("again" .. i)
  end
  eq(#buf.lines, 5, "the view stays expanded")
  eq(buf.lines[1], "again1")
end)

case("tool_view_header_preserved_after_toggle", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  view:set_header({ "$ echo hello", { { "---", "dim" } } })
  for i = 1, 10 do
    view:append("line" .. i)
  end
  view:toggle()
  eq(buf.lines[1], "$ echo hello")
  eq(buf.lines[2][1][1], "---")
  eq(buf.lines[3], "line1")
  eq(buf.lines[12], "line10")
end)

case("tool_view_uncapped_leaves_click_to_its_caller", function()
  local buf = mock_buf()
  ToolView.new(buf, { max_lines = math.huge, keep = "head" })
  eq(buf.on_click, nil)
end)

case("tool_view_tool_opts_reads_the_tool_line_setting", function()
  local ctx = {
    tool_output_lines = function()
      return { grep = 4 }
    end,
  }
  local opts = ToolView.tool_opts(ctx, "grep", { max_line_bytes = 9 })
  eq(opts.max_lines, 4)
  eq(opts.keep, "head")
  eq(opts.max_line_bytes, 9)
  eq(ToolView.tool_opts(nil, "grep").max_lines, nil, "no ctx leaves the view default")
end)

case("tool_view_no_truncate_single_line", function()
  for _, mode in ipairs({ "tail", "head" }) do
    local buf = mock_buf()
    local view = ToolView.new(buf, { max_lines = 3, keep = mode })
    for i = 1, 4 do
      view:append("line" .. i)
    end
    if mode == "head" then
      view:finish()
    end
    eq(#buf.lines, 4, mode .. ": should inline the single skipped line")
    eq(buf.lines[1], "line1", mode)
    eq(buf.lines[4], "line4", mode)
  end
end)

case("tool_view_append_after_toggle_still_works", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  for i = 1, 5 do
    view:append("line" .. i)
  end
  view:toggle()
  view:append("line6")
  eq(buf.lines[6], "line6")
end)

case("tool_view_max_line_bytes_truncates_string_line", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail", max_line_bytes = 10 })
  view:append(string.rep("a", 20))
  eq(buf.lines[1], string.rep("a", 10) .. "[line truncated]")
  assert(buf.lines[1]:find("%[line truncated%]"), "truncated line should be marked")
end)

case("tool_view_max_line_bytes_truncates_span_line", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail", max_line_bytes = 12 })
  view:append({ { "hello", "dim" }, " ", { "worldoverflow", "error" } })
  eq(buf.lines[1][1][1], "hello")
  eq(buf.lines[1][1][2], "dim")
  eq(buf.lines[1][3][2], "error")
  assert(buf.lines[1][3][1]:find("%[line truncated%]"), "span should be marked truncated")
end)

case("tool_view_max_line_bytes_keeps_unstyled_spans_as_tables", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail", max_line_bytes = 10 })
  view:append({ { "│ ", "dim" }, { string.rep("a", 20) } })
  eq(type(buf.lines[1][2]), "table")
  eq(buf.lines[1][2][1], string.rep("a", 6) .. "[line truncated]")
end)

case("tool_view_max_line_bytes_utf8_safe", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail", max_line_bytes = 10 })
  view:append("éééééééééé")
  eq(buf.lines[1], string.rep("é", 5) .. "[line truncated]")
end)

-- Distinct lines, since equal strings are stored once.
case("tool_view_keeps_long_lines_cut_in_memory", function()
  local line_bytes, lines = 1024 * 1024, 200
  local view = ToolView.new(mock_buf(), { max_lines = 80, keep = "tail", max_line_bytes = 1000 })
  local before = gcinfo()
  for i = 1, lines do
    view:append(i .. string.rep("x", line_bytes))
  end
  local grown_kib = gcinfo() - before
  assert(grown_kib < lines * line_bytes / 1024 / 2, grown_kib .. " KiB held for a view of cut lines")
end)

-- A cut line is longer than the cap by its marker, so it must be cut once.
case("tool_view_cuts_a_stored_line_once", function()
  local cut = string.rep("é", 4) .. "[line truncated]"
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 1, keep = "head", max_line_bytes = 9 })
  view:append(string.rep("é", 10))
  view:append("short")
  view:toggle()
  eq(buf.lines[1], cut)
  view:update_line(1, { { string.rep("é", 10), "keyword" } })
  view:toggle()
  eq(buf.lines[1][1][1], cut)
  eq(buf.lines[1][1][2], "keyword")
end)

case("tool_view_max_line_bytes_default_off", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "tail" })
  local long = string.rep("a", 100)
  view:append(long)
  eq(buf.lines[1], long)
end)

local RESTORE_OPTS = { max_lines = 10, keep = "head", width = 80 }
local RESTORE_OUTPUT = "**bold** line\nsecond line"
local RENDERED = "rendered by markdown"

local function all_text(lines)
  local out = {}
  for _, line in ipairs(lines) do
    if type(line) == "string" then
      out[#out + 1] = line
    else
      for _, span in ipairs(line) do
        out[#out + 1] = span[1]
      end
    end
  end
  return table.concat(out, "\n")
end

-- Restores {output} with {markdown} standing in for the real renderer; returns
-- the text that reached the buf and how many times the renderer ran.
local function restore_markdown(output, is_error, markdown)
  local buf = mock_buf()
  local original = { buf = makima.ui.buf, markdown = makima.ui.markdown }
  local calls = 0
  makima.ui.buf = function()
    return buf
  end
  makima.ui.markdown = function(...)
    calls = calls + 1
    return markdown(...)
  end
  local ok, err = pcall(ToolView.restore_markdown, output, is_error, RESTORE_OPTS)
  makima.ui.buf, makima.ui.markdown = original.buf, original.markdown
  assert(ok, tostring(err))
  return all_text(buf.lines), calls
end

local function markdown_marker()
  return { { { RENDERED, "md" } } }
end

case("tool_view_restore_markdown_renders_markdown", function()
  local text, calls = restore_markdown(RESTORE_OUTPUT, false, markdown_marker)
  eq(calls, 1, "output must go through markdown rendering")
  eq(text, RENDERED, "the rendered lines are what reaches the buf")
end)

case("tool_view_restore_markdown_keeps_errors_plain", function()
  local text, calls = restore_markdown(RESTORE_OUTPUT, true, markdown_marker)
  eq(calls, 0, "error output must never reach the markdown renderer")
  eq(text, RESTORE_OUTPUT, "error output must render verbatim")
end)

case("tool_view_restore_markdown_falls_back_when_rendering_fails", function()
  local text = restore_markdown(RESTORE_OUTPUT, false, function()
    error("renderer blew up")
  end)
  eq(text, RESTORE_OUTPUT, "a failing renderer must not swallow the output")
end)

local TextInput = require("makima.text_input")

local R = TextInput.Result

case("text_input_unknown_key_returns_ignored", function()
  local input = TextInput.new()
  eq(input:handle_key("ctrl+z"), R.IGNORED)
  eq(input:handle_key("f1"), R.IGNORED)
end)

case("text_input_multibyte_key_inserts_single_codepoint", function()
  local input = TextInput.new()
  eq(input:handle_key("你"), R.CHANGED, "single CJK codepoint key is inserted, not ignored by byte length")
  eq(input:value(), "你")
  input:handle_key("好")
  eq(input:value(), "你好")
  input:handle_key("left")
  eq(input:char_before_cursor(), "你")
end)

case("text_input_render_format", function()
  local input = TextInput.new()
  input:handle_key("a")
  input:handle_key("b")
  input:handle_key("left")
  local r = input:render("> ")
  eq(#r.lines, 1)
  eq(r.cursor_row, 1)
  local spans = r.lines[1]
  eq(#spans, 4)
  eq(spans[1][1], "> ")
  eq(spans[1][2], "dim")
  eq(spans[2][1], "a")
  eq(spans[2][2], "")
  eq(spans[3][1], "b")
  eq(spans[3][2], "cursor")
  eq(spans[4][1], "")
  eq(spans[4][2], "")
end)

case("text_input_is_empty", function()
  local input = TextInput.new()
  eq(input:is_empty(), true)
  input:handle_key("x")
  eq(input:is_empty(), false)
end)

case("text_input_utf8_insert_navigate_delete_render", function()
  local input = TextInput.new()
  input:insert_text("héllo — wörld")
  eq(input:value(), "héllo — wörld", "paste preserves multibyte text")
  eq(input:char_before_cursor(), "d", "char_before_cursor over single-byte")

  input = TextInput.new()
  input:insert_text("aé")
  eq(input.col, 3, "cursor at end of 'aé' (1 + 2 bytes)")
  input:handle_key("left")
  eq(input.col, 1, "left jumps over whole codepoint")
  eq(input:char_before_cursor(), "a")
  input:handle_key("right")
  eq(input.col, 3, "right jumps over whole codepoint")
  input:handle_key("backspace")
  eq(input:value(), "a", "backspace removes whole codepoint")

  input = TextInput.new()
  input:insert_text("aé")
  input:handle_key("left")
  local spans = input:render("> ").lines[1]
  eq(spans[2][1], "a", "text before cursor")
  eq(spans[3][1], "é", "cursor span is whole codepoint")
  eq(spans[3][2], "cursor")
end)

case("text_input_insert_text_table_driven", function()
  local cases = {
    { "foo\nbar\nbaz", 3, "foo\nbar\nbaz", 3, 3 },
    { "a\n", 2, "a\n", 2, 0 },
    { "\nx", 2, "\nx", 2, 1 },
    { "\n\n\n", 4, "\n\n\n", 4, 0 },
    { "é\nö\n世界", 3, "é\nö\n世界", 3, #"世界" },
  }
  for i, c in ipairs(cases) do
    local input = TextInput.new()
    input:insert_text(c[1])
    eq(input:line_count(), c[2], "case " .. i .. ": line_count")
    eq(input:value(), c[3], "case " .. i .. ": value")
    eq(input.line, c[4], "case " .. i .. ": line")
    eq(input.col, c[5], "case " .. i .. ": col")
  end
end)

case("text_input_newline_table_driven", function()
  local cases = {
    { { "left", "left" }, "hel\nlo" },
    { { "home" }, "\nhello" },
    { { "end" }, "hello\n" },
  }
  for i, c in ipairs(cases) do
    local input = TextInput.new()
    input:insert_text("hello")
    for _, k in ipairs(c[1]) do
      input:handle_key(k)
    end
    input:handle_key("newline")
    eq(input:value(), c[2], "case " .. i)
    eq(input:line_count(), 2, "case " .. i .. ": two lines")
    eq(input.line, 2, "case " .. i .. ": cursor on new line")
    eq(input.col, 0, "case " .. i .. ": cursor at col 0")
  end
end)

case("text_input_up_down_navigation_clamps_and_no_ops", function()
  local input = TextInput.new()
  input:insert_text("abc\nlonger_line")
  eq(input.line, 2)
  eq(input.col, 11, "cursor at end of longer line")
  input:handle_key("up")
  eq(input.line, 1)
  eq(input.col, 3, "col clamps to short line length")
  input:handle_key("up")
  eq(input.line, 1, "up at line 1 is a no-op")
  input:handle_key("down")
  input:handle_key("down")
  eq(input.line, 2, "down at last line is a no-op")
end)

case("text_input_cursor_wraps_across_line_boundaries", function()
  local input = TextInput.new()
  input:insert_text("abc\nxy")
  input:handle_key("home")
  input:handle_key("left")
  eq(input.line, 1)
  eq(input.col, 3, "left at col 0 lands at end of previous line")
  input:handle_key("right")
  eq(input.line, 2)
  eq(input.col, 0, "right at end of non-last line goes to start of next")
end)

case("text_input_backspace_joins_lines_table_driven", function()
  local cases = {
    { "foo\nbar", { "home" }, "foobar", 1, 3 },
    { "\nabc", { "home" }, "abc", 1, 0 },
    { "a\nb", { "end", "backspace" }, "a", 1, 1 },
  }
  for i, c in ipairs(cases) do
    local input = TextInput.new()
    input:insert_text(c[1])
    for _, k in ipairs(c[2]) do
      input:handle_key(k)
    end
    input:handle_key("backspace")
    eq(input:value(), c[3], "case " .. i .. ": value")
    eq(input.line, c[4], "case " .. i .. ": line")
    eq(input.col, c[5], "case " .. i .. ": col")
    eq(input:line_count(), 1, "case " .. i .. ": joined to one line")
  end
end)

case("text_input_empty_input_movement_is_noop_and_char_before_cursor_is_nil", function()
  local input = TextInput.new()
  for _, k in ipairs({ "left", "right", "up", "down", "backspace" }) do
    input:handle_key(k)
  end
  eq(input:value(), "")
  eq(input:line_count(), 1)
  eq(input.line, 1)
  eq(input.col, 0)
  eq(input:char_before_cursor(), nil, "no char before cursor at start of empty input")

  input = TextInput.new()
  input:insert_text("abc\ndef")
  input:handle_key("home")
  eq(input:char_before_cursor(), nil, "no char before cursor at col 0 on non-first line")
end)

case("text_input_ctrl_w_consumes_trailing_spaces_then_word", function()
  local input = TextInput.new()
  input:insert_text("hello world  ")
  input:handle_key("ctrl+w")
  eq(input:value(), "hello ", "single ctrl+w eats trailing spaces AND the word")
  input:handle_key("ctrl+w")
  eq(input:value(), "", "second ctrl+w eats what is left")
end)

case("text_input_render_multiline_padding_and_cursor", function()
  local input = TextInput.new()
  input:insert_text("line1\nline2")
  local prefix = "> "
  local r = input:render(prefix, #prefix)
  eq(#r.lines, 2, "one render row per logical line")
  eq(r.cursor_row, 2, "cursor on second logical line")
  eq(r.lines[1][1][1], prefix, "first row uses the prefix")
  eq(r.lines[2][1][1], string.rep(" ", #prefix), "continuation rows use blank padding")
  eq(r.lines[1][2][1], "line1", "non-cursor row renders text in one span")
  local saw_cursor
  for _, span in ipairs(r.lines[2]) do
    if span[2] == "cursor" then
      saw_cursor = true
    end
  end
  assert(saw_cursor, "cursor span must appear on the row holding the cursor")
end)

local function span_text(row)
  local parts = {}
  for _, span in ipairs(row) do
    parts[#parts + 1] = span[1]
  end
  return table.concat(parts)
end

local function find_cursor_char(row)
  for _, span in ipairs(row) do
    if span[2] == "cursor" then
      return span[1]
    end
  end
end

case("text_input_render_wraps_long_line", function()
  local input = TextInput.new()
  input:insert_text("abcdefghij")
  local r = input:render("> ", 2, 8)
  eq(#r.lines, 2, "10 chars at usable=6 produces 2 visual rows")
  eq(r.cursor_row, 2, "cursor on last visual row")
  eq(find_cursor_char(r.lines[2]), " ", "cursor at end is a space")
end)

case("text_input_render_wrap_cursor_mid_line", function()
  local input = TextInput.new()
  input:insert_text("abcdefghij")
  for _ = 1, 5 do
    input:handle_key("left")
  end
  local r = input:render("> ", 2, 8)
  eq(#r.lines, 2, "still 2 visual rows")
  eq(r.cursor_row, 1, "cursor in first chunk")
  eq(find_cursor_char(r.lines[1]), "f", "cursor on 'f'")
end)

case("text_input_render_wrap_multiline", function()
  local input = TextInput.new()
  input:insert_text("abcdefghij\n1234567890")
  local r = input:render("> ", 2, 8)
  eq(#r.lines, 4, "each logical line wraps into 2 visual rows")
  eq(r.cursor_row, 4, "cursor on last visual row of second logical line")
end)

case("text_input_render_degenerate_width", function()
  local input = TextInput.new()
  input:insert_text("abc")
  local r = input:render("", 0, 1)
  eq(#r.lines, 3, "usable=1 means one char per visual row")
  eq(r.cursor_row, 3, "cursor on last row")
end)

case("text_input_render_empty_input_with_width", function()
  local input = TextInput.new()
  local r = input:render("> ", 2, 10)
  eq(#r.lines, 1, "empty input still produces one row")
  eq(r.cursor_row, 1, "cursor on that single row")
  eq(find_cursor_char(r.lines[1]), " ", "cursor is a space on empty input")
end)

case("text_input_render_wrap_utf8_multibyte_at_boundary", function()
  local input = TextInput.new()
  input:insert_text("aaéé")
  local r = input:render("", 0, 3)
  eq(#r.lines, 2, "4 codepoints at usable=3 wraps into 2 rows")
  eq(span_text(r.lines[1]), "aaé", "first chunk has 3 codepoints")
  local second = span_text(r.lines[2])
  assert(second:find("é"), "second chunk contains the remaining é")
  eq(r.cursor_row, 2, "cursor on second row")
end)

case("text_input_render_wrap_cursor_at_exact_chunk_boundary", function()
  local input = TextInput.new()
  input:insert_text("abcdef")
  for _ = 1, 3 do
    input:handle_key("left")
  end
  local r = input:render("", 0, 3)
  eq(#r.lines, 2, "6 chars at usable=3 -> 2 rows")
  eq(r.cursor_row, 2, "cursor col=3 lands in second chunk")
  eq(find_cursor_char(r.lines[2]), "d", "cursor char is 'd'")
end)

case("text_input_render_exact_fit_no_extra_row", function()
  local input = TextInput.new()
  input:insert_text("abcdef")
  local r = input:render(">>", 2, 8)
  eq(#r.lines, 1, "6 chars exactly fills usable=6, no extra row")
  eq(r.cursor_row, 1)
end)

case("text_input_render_empty_lines_in_multiline_with_width", function()
  local input = TextInput.new()
  input:insert_text("ab\n\ncd")
  local r = input:render("> ", 2, 10)
  eq(#r.lines, 3, "three logical lines produce three visual rows")
  eq(r.cursor_row, 3, "cursor on last line")
end)

case("text_input_render_cursor_at_start_with_wrapping", function()
  local input = TextInput.new()
  input:insert_text("abcdef")
  input:handle_key("home")
  local r = input:render("", 0, 3)
  eq(r.cursor_row, 1, "cursor at col=0 is in the first chunk")
  eq(find_cursor_char(r.lines[1]), "a", "cursor on first char 'a'")
end)

case("text_input_render_prefix_width_override", function()
  local input = TextInput.new()
  input:insert_text("abcdefgh")
  local r = input:render("X", 4, 8)
  eq(#r.lines, 2, "usable = 8-4 = 4, 8 chars wraps into 2 rows")
  local first = span_text(r.lines[1])
  assert(first:sub(1, 1) == "X", "first row starts with actual prefix 'X'")
  local second = span_text(r.lines[2])
  assert(second:sub(1, 4) == "    ", "continuation uses prefix_width=4 spaces of padding")
end)

case("text_input_invariants_hold_under_random_sequence", function()
  TextInput._debug = true
  local input = TextInput.new()
  local keys = {
    "a",
    "b",
    "c",
    "x",
    "é",
    "space",
    "newline",
    "left",
    "right",
    "up",
    "down",
    "home",
    "end",
    "backspace",
    "delete",
    "ctrl+w",
    "ctrl+left",
    "ctrl+right",
    "ctrl+a",
    "ctrl+k",
    "alt+d",
    "alt+b",
    "alt+f",
  }
  math.randomseed(0xC0FFEE)
  local ok, err = pcall(function()
    for _ = 1, 2000 do
      local k = keys[math.random(#keys)]
      if k == "é" then
        input:insert_text("é")
      else
        input:handle_key(k)
      end
    end
  end)
  TextInput._debug = false
  assert(ok, err)
end)

-- Inline parity cases. Each case sets up an initial value/cursor, applies a
-- sequence of keys, and asserts final value+cursor. Add a case here whenever
-- you change handle_key semantics. Lives in Lua now that there is no second
-- implementation to cross-check against; if a Rust TextBuffer comes back,
-- promote this back to a shared golden file.
local TRACE_CASES = {
  {
    name = "plain_insert",
    initial = "",
    cur = { 1, 0 },
    keys = { "h", "i" },
    final_value = "hi",
    final_cur = { 1, 2 },
  },
  {
    name = "backspace_deletes_char",
    initial = "abc",
    cur = { 1, 3 },
    keys = { "backspace" },
    final_value = "ab",
    final_cur = { 1, 2 },
  },
  {
    name = "delete_at_end_joins_lines",
    initial = "ab\ncd",
    cur = { 1, 2 },
    keys = { "delete" },
    final_value = "abcd",
    final_cur = { 1, 2 },
  },
  {
    name = "shift_backspace_deletes_char",
    initial = "ab",
    cur = { 1, 2 },
    keys = { "shift+backspace" },
    final_value = "a",
    final_cur = { 1, 1 },
  },
  {
    name = "backspace_at_line_start_joins",
    initial = "ab\ncd",
    cur = { 2, 0 },
    keys = { "backspace" },
    final_value = "abcd",
    final_cur = { 1, 2 },
  },
  {
    name = "left_then_right_round_trips",
    initial = "abc",
    cur = { 1, 2 },
    keys = { "left", "right" },
    final_value = "abc",
    final_cur = { 1, 2 },
  },
  {
    name = "right_wraps_to_next_line",
    initial = "ab\ncd",
    cur = { 1, 2 },
    keys = { "right" },
    final_value = "ab\ncd",
    final_cur = { 2, 0 },
  },
  {
    name = "left_wraps_to_prev_line",
    initial = "ab\ncd",
    cur = { 2, 0 },
    keys = { "left" },
    final_value = "ab\ncd",
    final_cur = { 1, 2 },
  },
  {
    name = "home_jumps_to_col_zero",
    initial = "hello",
    cur = { 1, 5 },
    keys = { "home" },
    final_value = "hello",
    final_cur = { 1, 0 },
  },
  {
    name = "end_jumps_to_line_length",
    initial = "hello",
    cur = { 1, 0 },
    keys = { "end" },
    final_value = "hello",
    final_cur = { 1, 5 },
  },
  {
    name = "up_clamps_to_short_line",
    initial = "abc\nlonger_line",
    cur = { 2, 11 },
    keys = { "up" },
    final_value = "abc\nlonger_line",
    final_cur = { 1, 3 },
  },
  {
    name = "down_moves_to_next_line",
    initial = "ab\ncd",
    cur = { 1, 0 },
    keys = { "down" },
    final_value = "ab\ncd",
    final_cur = { 2, 0 },
  },
  {
    name = "ctrl_left_jumps_word",
    initial = "hello world",
    cur = { 1, 11 },
    keys = { "ctrl+left" },
    final_value = "hello world",
    final_cur = { 1, 6 },
  },
  {
    name = "ctrl_left_twice_lands_at_zero",
    initial = "hello world",
    cur = { 1, 11 },
    keys = { "ctrl+left", "ctrl+left" },
    final_value = "hello world",
    final_cur = { 1, 0 },
  },
  {
    name = "ctrl_right_jumps_word",
    initial = "hello world",
    cur = { 1, 0 },
    keys = { "ctrl+right" },
    final_value = "hello world",
    final_cur = { 1, 5 },
  },
  {
    name = "ctrl_right_eats_leading_spaces_then_word",
    initial = "hello  ",
    cur = { 1, 0 },
    keys = { "ctrl+right" },
    final_value = "hello  ",
    final_cur = { 1, 5 },
  },
  {
    name = "ctrl_left_eats_leading_spaces_then_word",
    initial = "  hello",
    cur = { 1, 7 },
    keys = { "ctrl+left" },
    final_value = "  hello",
    final_cur = { 1, 2 },
  },
  {
    name = "ctrl_w_eats_trailing_spaces_and_word",
    initial = "hello world  ",
    cur = { 1, 13 },
    keys = { "ctrl+w" },
    final_value = "hello ",
    final_cur = { 1, 6 },
  },
  {
    name = "ctrl_w_twice_clears_input",
    initial = "hello world",
    cur = { 1, 11 },
    keys = { "ctrl+w", "ctrl+w" },
    final_value = "",
    final_cur = { 1, 0 },
  },
  {
    name = "ctrl_w_at_line_start_joins",
    initial = "ab\ncd",
    cur = { 2, 0 },
    keys = { "ctrl+w" },
    final_value = "abcd",
    final_cur = { 1, 2 },
  },
  {
    name = "ctrl_delete_eats_word_after",
    initial = "hello world",
    cur = { 1, 0 },
    keys = { "ctrl+delete" },
    final_value = " world",
    final_cur = { 1, 0 },
  },
  {
    name = "alt_d_eats_word_after_space",
    initial = "hello world",
    cur = { 1, 6 },
    keys = { "alt+d" },
    final_value = "hello ",
    final_cur = { 1, 6 },
  },
  {
    name = "ctrl_delete_at_line_end_joins",
    initial = "ab\ncd",
    cur = { 1, 2 },
    keys = { "ctrl+delete" },
    final_value = "abcd",
    final_cur = { 1, 2 },
  },
  {
    name = "ctrl_k_truncates_line",
    initial = "hello world",
    cur = { 1, 5 },
    keys = { "ctrl+k" },
    final_value = "hello",
    final_cur = { 1, 5 },
  },
  {
    name = "ctrl_k_at_line_end_joins",
    initial = "ab\ncd",
    cur = { 1, 2 },
    keys = { "ctrl+k" },
    final_value = "ab\ncd",
    final_cur = { 1, 2 },
  },
  {
    name = "ctrl_a_moves_home",
    initial = "hello",
    cur = { 1, 5 },
    keys = { "ctrl+a" },
    final_value = "hello",
    final_cur = { 1, 0 },
  },
  {
    name = "alt_b_aliases_ctrl_left",
    initial = "hello world",
    cur = { 1, 11 },
    keys = { "alt+b" },
    final_value = "hello world",
    final_cur = { 1, 6 },
  },
  {
    name = "alt_f_aliases_ctrl_right",
    initial = "hello world",
    cur = { 1, 0 },
    keys = { "alt+f" },
    final_value = "hello world",
    final_cur = { 1, 5 },
  },
  {
    name = "newline_splits_line",
    initial = "abcd",
    cur = { 1, 2 },
    keys = { "newline" },
    final_value = "ab\ncd",
    final_cur = { 2, 0 },
  },
  {
    name = "space_inserts_a_space",
    initial = "abcd",
    cur = { 1, 2 },
    keys = { "space" },
    final_value = "ab cd",
    final_cur = { 1, 3 },
  },
  {
    name = "utf8_left_over_multibyte",
    initial = "aé",
    cur = { 1, 3 },
    keys = { "left" },
    final_value = "aé",
    final_cur = { 1, 1 },
  },
  {
    name = "utf8_backspace_removes_codepoint",
    initial = "aé",
    cur = { 1, 3 },
    keys = { "backspace" },
    final_value = "a",
    final_cur = { 1, 1 },
  },
  {
    name = "utf8_ctrl_w_eats_multibyte_word",
    initial = "hello wörld",
    cur = { 1, 12 },
    keys = { "ctrl+w" },
    final_value = "hello ",
    final_cur = { 1, 6 },
  },
  {
    name = "tab_is_whitespace_for_ctrl_w",
    initial = "hello\tworld",
    cur = { 1, 11 },
    keys = { "ctrl+w" },
    final_value = "hello\t",
    final_cur = { 1, 6 },
  },
  {
    name = "ignored_backspace_at_buffer_start",
    initial = "",
    cur = { 1, 0 },
    keys = { "backspace" },
    final_value = "",
    final_cur = { 1, 0 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_left_at_buffer_start",
    initial = "abc",
    cur = { 1, 0 },
    keys = { "left" },
    final_value = "abc",
    final_cur = { 1, 0 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_right_at_buffer_end",
    initial = "abc",
    cur = { 1, 3 },
    keys = { "right" },
    final_value = "abc",
    final_cur = { 1, 3 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_up_on_first_line",
    initial = "abc",
    cur = { 1, 1 },
    keys = { "up" },
    final_value = "abc",
    final_cur = { 1, 1 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_down_on_last_line",
    initial = "abc",
    cur = { 1, 1 },
    keys = { "down" },
    final_value = "abc",
    final_cur = { 1, 1 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_ctrl_w_at_buffer_start",
    initial = "abc",
    cur = { 1, 0 },
    keys = { "ctrl+w" },
    final_value = "abc",
    final_cur = { 1, 0 },
    results = { R.IGNORED },
  },
  {
    name = "ignored_delete_at_buffer_end",
    initial = "abc",
    cur = { 1, 3 },
    keys = { "delete" },
    final_value = "abc",
    final_cur = { 1, 3 },
    results = { R.IGNORED },
  },
}

case("text_input_trace_cases", function()
  for _, c in ipairs(TRACE_CASES) do
    local input = TextInput.new()
    input:insert_text(c.initial)
    input.line, input.col = c.cur[1], c.cur[2]
    local got = {}
    for _, k in ipairs(c.keys) do
      got[#got + 1] = input:handle_key(k)
    end
    eq(input:value(), c.final_value, c.name .. ": value")
    eq(input.line, c.final_cur[1], c.name .. ": cursor line")
    eq(input.col, c.final_cur[2], c.name .. ": cursor col")
    if c.results then
      for i, want in ipairs(c.results) do
        eq(got[i], want, c.name .. ": key " .. i .. " result")
      end
    end
  end
end)

case("set_highlight_number_width_scales", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 200 })
  local lines = {}
  for i = 1, 100 do
    lines[i] = "x"
  end
  local content = table.concat(lines, "\n")
  local ok = view:set_highlight(content, "txt")
  eq(ok, true)
  eq(#buf.lines, 100)
  local first_nr = buf.lines[1][1][1]
  local last_nr = buf.lines[100][1][1]
  eq(first_nr, "  1 ", "3-digit width for 100 lines, right-aligned")
  eq(last_nr, "100 ", "line 100 should fill the width")
  eq(buf.lines[1][1][2], "line_nr")
end)

case("set_highlight_empty_content_returns_false", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3 })
  eq(view:set_highlight("", "txt"), false)
  eq(view:set_highlight("\n", "txt"), false)
  eq(buf.lines, nil, "nothing flushed for empty content")
end)

case("set_highlight_toggle_keeps_lines_and_collapses_back", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 3, keep = "head" })
  eq(view:set_highlight("a\nb\nc\nd\ne", "txt"), true)

  view:toggle()
  eq(#buf.lines, 5, "expanded renders every line")
  eq(buf.lines[1][2][1], "a")
  eq(buf.lines[5][2][1], "e")

  view:toggle()
  eq(buf.lines[3][2][1], "c", "collapsed shows the head window")
  eq(buf.lines[4][1][1], "... (2 lines) (click to expand)")
end)

local RENDERED_MARKDOWN = "rendered"

-- Runs {fn} with Markdown rendered as one line `RENDERED_MARKDOWN`, and the
-- tasks it starts held back. Hands {fn} a function that runs the held tasks.
-- Returns how often Markdown was rendered and the last text rendered.
local function with_markdown(fn)
  local original = { markdown = makima.ui.markdown, run = makima.async.run }
  local calls, tasks, last = 0, {}, nil
  makima.ui.markdown = function(text)
    calls = calls + 1
    last = text
    return { { { RENDERED_MARKDOWN, "md" } } }
  end
  makima.async.run = function(task)
    tasks[#tasks + 1] = task
  end
  local ok, err = pcall(fn, function()
    for _, task in ipairs(tasks) do
      task()
    end
  end)
  makima.ui.markdown, makima.async.run = original.markdown, original.run
  assert(ok, tostring(err))
  return calls, last
end

case("set_markdown_shows_plain_lines_until_rendered", function()
  local prefix = "> "
  with_markdown(function(run_tasks)
    local buf = mock_buf()
    local view = ToolView.new(buf, { max_lines = 10 })
    local rendered = 0
    eq(
      view:set_markdown("a\nb", {
        prefix = prefix,
        on_rendered = function()
          rendered = rendered + 1
        end,
      }),
      true
    )
    eq(#buf.lines, 2, "plain lines at once")
    eq(buf.lines[1][1][1], prefix)
    eq(buf.lines[2][2][1], "b")
    run_tasks()
    eq(#buf.lines, 1, "the rendering replaces them")
    eq(buf.lines[1][1][1], prefix)
    eq(buf.lines[1][2][1], RENDERED_MARKDOWN)
    eq(rendered, 1, "the caller hears of it")
  end)
end)

case("set_markdown_empty_text_returns_false", function()
  local calls = with_markdown(function(run_tasks)
    local buf = mock_buf()
    local view = ToolView.new(buf, { max_lines = 3 })
    eq(view:set_markdown(""), false)
    eq(view:set_markdown("\n"), false)
    eq(view:set_markdown(nil), false)
    run_tasks()
    eq(buf.lines, nil, "nothing flushed for empty text")
  end)
  eq(calls, 0)
end)

case("set_markdown_renders_only_the_lines_it_keeps", function()
  local buf = mock_buf()
  local _, rendered = with_markdown(function(run_tasks)
    local view = ToolView.new(buf, { max_lines = 10, max_expand_lines = 2, keep = "head" })
    view:set_markdown("a\nb\nc\nd\n")
    run_tasks()
    view:toggle()
  end)
  eq(rendered, "a\nb")
  eq(buf.lines[#buf.lines][1][1], "2 lines omitted")
end)

case("set_markdown_tells_of_one_omitted_line", function()
  local buf = mock_buf()
  local view
  with_markdown(function(run_tasks)
    view = ToolView.new(buf, { max_lines = 10, max_expand_lines = 2, keep = "head" })
    view:set_markdown("a\nb\nc")
    run_tasks()
  end)
  eq(buf.lines[#buf.lines][1][1], "... (1 lines) (click to expand)")
  eq(view:visible_count(), 1, "the notice is no content row")
end)

-- Each kept line costs tables, so a document of millions of short lines must
-- not become one table per line before the cap applies.
case("set_markdown_builds_only_the_lines_it_keeps", function()
  local buf = mock_buf()
  local appended = 0
  with_markdown(function(run_tasks)
    local view = ToolView.new(buf, { max_lines = 10, max_expand_lines = 2, keep = "head" })
    local append = view.append
    view.append = function(...)
      appended = appended + 1
      return append(...)
    end
    view:set_markdown(string.rep("line\n", 100000))
    view:finish()
    eq(appended, 2, "plain lines built")
    view:toggle()
    eq(buf.lines[#buf.lines][1][1], "99998 lines omitted", "before the rendering")
    run_tasks()
  end)
  eq(buf.lines[#buf.lines][1][1], "99998 lines omitted", "after the rendering")
end)

-- Markdown that the renderer draws as no line at all.
local RENDERS_NOTHING = "<br>"

case("set_markdown_keeps_plain_lines_when_nothing_renders", function()
  local buf = mock_buf()
  local view = ToolView.new(buf, { max_lines = 10 })
  local original_run = makima.async.run
  makima.async.run = function(task)
    task()
  end
  local ok, err = pcall(view.set_markdown, view, RENDERS_NOTHING)
  makima.async.run = original_run
  assert(ok, tostring(err))
  eq(buf.lines[1][1][1], RENDERS_NOTHING)
end)

case("restore_markdown_keeps_plain_lines_when_nothing_renders", function()
  local buf = ToolView.restore_markdown(RENDERS_NOTHING, false, { width = 80 })
  eq(buf:get_lines()[1][1][1], RENDERS_NOTHING)
end)

for _, c in ipairs({
  { "/skills/review/SKILL.md", 1 },
  { "notes.MARKDOWN", 1 },
  { "gotchas", 1 },
  { "plugin.lua", 0 },
}) do
  local path, expected = c[1], c[2]
  case("set_document_renders_markdown_of_" .. path, function()
    local calls = with_markdown(function(run_tasks)
      local view = ToolView.new(mock_buf(), { max_lines = 10 })
      eq(view:set_document("**a**", path), true)
      if expected > 0 then
        run_tasks()
      end
    end)
    eq(calls, expected)
  end)
end

local Spans = require("makima.spans")

case("match_spans_ascii", function()
  local spans = Spans.match_spans("alphabet", { 1, 4, 8 }, "item", "match")
  eq(#spans, 5)
  eq(spans[1][1], "a")
  eq(spans[1][2], "match")
  eq(spans[2][1], "lp")
  eq(spans[2][2], "item")
  eq(spans[3][1], "h")
  eq(spans[3][2], "match")
  eq(spans[4][1], "abe")
  eq(spans[4][2], "item")
  eq(spans[5][1], "t")
  eq(spans[5][2], "match")
end)

case("match_spans_cjk", function()
  local spans = Spans.match_spans("你好世界", { 2, 3 }, "item", "match")
  eq(#spans, 3, "adjacent CJK codepoints merge, bytes line up")
  eq(spans[1][1], "你")
  eq(spans[1][2], "item")
  eq(spans[2][1], "好世")
  eq(spans[2][2], "match")
  eq(spans[3][1], "界")
  eq(spans[3][2], "item")
end)

case("match_spans_no_indices_single_span", function()
  local spans = Spans.match_spans("hello", {}, "item", "match")
  eq(#spans, 1)
  eq(spans[1][1], "hello")
  eq(spans[1][2], "item")
end)

case("match_spans_adjacent", function()
  local spans = Spans.match_spans("review pr 441", { 8, 9, 11, 12, 13 }, "item", "match")
  eq(#spans, 4)
  eq(spans[1][1], "review ")
  eq(spans[1][2], "item")
  eq(spans[2][1], "pr")
  eq(spans[2][2], "match")
  eq(spans[3][1], " ")
  eq(spans[3][2], "item")
  eq(spans[4][1], "441")
  eq(spans[4][2], "match")
end)

local long_lines = require("makima.long_lines")
local LL_MAX = 10
local LONG = string.rep("L", 20)
local OTHER_LONG = string.rep("M", 20)

local function long_line_err(line_nr, size)
  return string.format(long_lines.LONG_LINE_CHANGED, line_nr, size, LL_MAX)
end

local function marker_err(line_nr)
  return string.format(long_lines.TRUNCATED_MARKER_ADDED.read, line_nr)
end

local MARKED = "abc" .. "[line truncated, +42 bytes]"
local LEGACY_MARKED = "abc[line truncated]"
local PREVIEW_MARKED = "abc[line cut: first 3 of 900 bytes]"
local UNICODE_SPACES = " \t" .. utf8.char(0xA0, 0x2003, 0x202F) .. "\t "
local MARKED_SPACED = MARKED .. UNICODE_SPACES
local LEGACY_SPACED = LEGACY_MARKED .. UNICODE_SPACES
local PREVIEW_SPACED = PREVIEW_MARKED .. UNICODE_SPACES

local function preview_err(line_nr)
  return string.format(long_lines.TRUNCATED_MARKER_ADDED.preview, line_nr)
end

local CHECK_WRITE_CASES = {
  { name = "keeps_unchanged_long_line", before = "a\n" .. LONG .. "\nb", after = "x\n" .. LONG .. "\ny" },
  { name = "allows_moved_long_line", before = LONG .. "\na\n", after = "a\n" .. LONG .. "\n" },
  {
    name = "rejects_altered_long_line",
    before = "a\n" .. LONG,
    after = "a\n" .. LONG:sub(1, 15),
    want = long_line_err(2, 20),
  },
  {
    name = "duplicate_long_line_collapse_rejected",
    before = LONG .. "\n" .. LONG,
    after = LONG,
    want = long_line_err(2, 20),
  },
  {
    name = "stripped_prefix_of_duplicate_rejected",
    before = LONG .. "\n" .. LONG,
    after = LONG .. "\n" .. LONG:sub(1, 12),
    want = long_line_err(2, 20),
  },
  { name = "ignores_short_lines", before = "short\nlines", after = "" },
  { name = "crlf_matches_lf", before = LONG .. "\r\nb\r\n", after = LONG .. "\nb\n" },
  { name = "multibyte_counts_bytes", before = string.rep("é", 6), after = "", want = long_line_err(1, 12) },
  { name = "other_long_line_unaffected", before = LONG .. "\n" .. OTHER_LONG, after = OTHER_LONG .. "\n" .. LONG },
}

for _, c in ipairs(CHECK_WRITE_CASES) do
  case("check_write_" .. c.name, function()
    eq(long_lines.check_write(c.before, c.after, LL_MAX), c.want)
  end)
end

local CHECK_REPLACE_LINES_CASES = {
  { name = "allows_deletion", content = "a\n" .. LONG .. "\nb", first = 2, last = 2, new = "" },
  {
    name = "rejects_dropped_long_line",
    content = "a\n" .. LONG .. "\nb",
    first = 1,
    last = 3,
    new = "a\nb",
    want = long_line_err(2, 20),
  },
  { name = "keeps_long_line", content = "a\n" .. LONG .. "\nb", first = 1, last = 3, new = "A\n" .. LONG .. "\nB" },
  { name = "only_checks_range", content = LONG .. "\na\nb", first = 2, last = 3, new = "x" },
  {
    name = "duplicate_collapse_rejected",
    content = LONG .. "\n" .. LONG,
    first = 1,
    last = 2,
    new = LONG,
    want = long_line_err(2, 20),
  },
}

for _, c in ipairs(CHECK_REPLACE_LINES_CASES) do
  case("check_replace_lines_" .. c.name, function()
    eq(long_lines.check_replace_lines(c.content, c.first, c.last, c.new, LL_MAX), c.want)
  end)
end

case("nil_line_limit_skips_long_line_checks", function()
  eq(long_lines.check_write("a\n" .. LONG, "a", nil), nil)
  eq(long_lines.check_replace_lines("a\n" .. LONG .. "\nb", 1, 3, "a\nb", nil), nil)
end)

local CHECK_MARKERS_CASES = {
  { name = "rejects_added_marker", before = "a", after = "a\n" .. MARKED, want = marker_err(2) },
  { name = "rejects_added_legacy_marker", before = "", after = LEGACY_MARKED, want = marker_err(1) },
  { name = "keeps_existing_marker_line", before = MARKED .. "\nold", after = MARKED .. "\nnew" },
  { name = "duplicate_rejected", before = MARKED, after = MARKED .. "\n" .. MARKED, want = marker_err(2) },
  {
    name = "changed_marker_line_rejected",
    before = MARKED,
    after = "xyz[line truncated, +42 bytes]",
    want = marker_err(1),
  },
  { name = "removing_marker_allowed", before = MARKED, after = "abc" },
  { name = "rejects_preview_cut_marker", before = "", after = PREVIEW_MARKED, want = preview_err(1) },
  { name = "rejects_marker_with_trailing_space", before = "", after = MARKED .. "  ", want = marker_err(1) },
  { name = "rejects_trailing_nbsp", before = "", after = MARKED .. utf8.char(0xA0), want = marker_err(1) },
  { name = "rejects_trailing_em_space", before = "", after = MARKED .. utf8.char(0x2003), want = marker_err(1) },
  { name = "rejects_trailing_narrow_nbsp", before = "", after = MARKED .. utf8.char(0x202F), want = marker_err(1) },
  { name = "rejects_mixed_unicode_trailing_whitespace", before = "", after = MARKED_SPACED, want = marker_err(1) },
  { name = "keeps_unicode_suffixed_marker", before = MARKED_SPACED, after = MARKED_SPACED },
  {
    name = "keeps_unicode_suffixed_legacy_marker",
    before = LEGACY_SPACED .. "\nold",
    after = LEGACY_SPACED .. "\nnew",
  },
  {
    name = "rejects_duplicate_unicode_suffixed_marker",
    before = MARKED_SPACED,
    after = MARKED_SPACED .. "\n" .. MARKED_SPACED,
    want = marker_err(2),
  },
  { name = "rejects_unicode_suffixed_legacy_marker", before = "", after = LEGACY_SPACED, want = marker_err(1) },
  { name = "rejects_unicode_suffixed_preview_marker", before = "", after = PREVIEW_SPACED, want = preview_err(1) },
  {
    name = "rejects_duplicate_unicode_suffixed_preview_marker",
    before = PREVIEW_SPACED,
    after = PREVIEW_SPACED .. "\n" .. PREVIEW_SPACED,
    want = preview_err(2),
  },
  { name = "ignores_non_numeric_marker", before = "", after = "abc[line truncated, +oops bytes]" .. UNICODE_SPACES },
  { name = "ignores_ordinary_brackets", before = "", after = "abc[ordinary brackets]" .. UNICODE_SPACES },
  { name = "ignores_marker_mid_line", before = "", after = "x [line truncated] y" },
}

for _, c in ipairs(CHECK_MARKERS_CASES) do
  case("check_markers_" .. c.name, function()
    eq(long_lines.check_markers(c.before, c.after), c.want)
  end)
end

case("check_markers_error_names_category", function()
  local err = long_lines.check_markers("", MARKED)
  assert(err and err:find("read or grep output", 1, true), tostring(err))
end)

case("text_input_click_tracks_display_cells_wrapping_and_utf8_bytes", function()
  local input = TextInput.new()
  input:insert_text("a界bc\néd")
  local rendered = input:render("❯ ", nil, 6)
  eq(#rendered.lines, 3, "wide characters wrap by cells")
  input:click(rendered, 1, 5)
  eq(input.line, 1)
  eq(input.col, 1, "second cell of wide glyph keeps its byte boundary")
  input:click(rendered, 2, 3)
  eq(input.col, #"a界b", "wrapped row starts at the correct byte")
  input:click(rendered, 3, 4)
  eq(input.line, 2)
  eq(input.col, #"é")
  input:insert_text("!")
  eq(input:value(), "a界bc\né!d")
  eq(input:click(rendered, 0, 1), R.IGNORED)
end)

case("text_input_click_clamps_to_prefix_and_row_end", function()
  local input = TextInput.new()
  input:insert_text("界\néx")
  local rendered = input:render("> ", 2, 20)
  input:click(rendered, 1, 1)
  eq(input.col, 0)
  input:click(rendered, 1, 99)
  eq(input.col, #"界")
  input:click(rendered, 2, 4)
  eq(input.col, #"é", "zero-width combining mark stays with its character")
end)

local function partial_view()
  local view = { painted = {}, finished = false }
  function view:append(lines)
    self.painted[#self.painted + 1] = lines
  end
  function view:clear()
    self.painted = {}
  end
  function view:finish()
    self.finished = true
  end
  return view
end

case("partial_cut_reports_elapsed_before_cut", function()
  local partial = require("makima.partial")
  local view = partial_view()
  local reply = partial.cut(view, "half", "cancelled", 10, os.time() - 12, { max_lines = 0 })
  local marker = reply.output_limits.trailer
  assert(marker:match("^%[cancelled by user after %d+s, output above is partial%]$"), marker)
  eq(view.painted[#view.painted][1][1], marker, "the marker is painted")
  assert(view.finished, "the view is closed")
end)

case("partial_cut_timeout_marker_keeps_budget", function()
  local partial = require("makima.partial")
  local view = partial_view()
  local reply = partial.cut(view, "", "timeout", 30, os.time(), {})
  eq(reply.output_limits.trailer, "[timed out after 30s, no output before the cut]")
  eq(#view.painted, 1, "an empty cut drops the placeholder and paints the marker")
end)

case("list_picker_clicks_filter_caret_and_respects_section_rows", function()
  local ListPicker = require("makima.list_picker")
  local original_buf, original_win = makima.ui.buf, makima.ui.open_win
  local lines, closed, step = {}, false, 0
  makima.ui.buf = function()
    return {
      set_lines = function(_, value)
        lines = value
      end,
    }
  end
  makima.ui.open_win = function()
    return {
      width = 40,
      height = 10,
      set_config = function() end,
      set_cursor = function() end,
      close = function()
        closed = true
      end,
      recv = function()
        step = step + 1
        if step == 1 then
          return { type = "paste", text = "ab" }
        end
        if step == 2 then
          return { type = "click", row = #lines, col = 3 }
        end
        if step == 3 then
          return { type = "key", key = "x" }
        end
        if step == 4 then
          assert(span_text(lines[#lines]):find("xab", 1, true), "click must move query caret")
          return { type = "click", row = 1, col = 2 }
        end
        if step == 5 then
          return { type = "click", row = 2, col = 3 }
        end
        return { type = "close" }
      end,
    }
  end
  local ok, result = pcall(ListPicker.open, {
    { label = "xab", section = "Group" },
    { label = "other", section = "Group" },
  })
  makima.ui.buf, makima.ui.open_win = original_buf, original_win
  assert(ok, tostring(result))
  eq(result.type, "choice")
  eq(result.index, 1)
  eq(closed, true)
end)

local LIST_PICKER_NOW = os.time()
local LIST_PICKER_NANOS_PER_SEC = 1000000000
local LIST_PICKER_NANOS_PER_MS = 1000000

local function list_picker_probe(events, items, opts)
  local ListPicker = require("makima.list_picker")
  local originals = {
    buf = makima.ui.buf,
    open_win = makima.ui.open_win,
    now = makima.time.now,
  }
  local clock = { secs = LIST_PICKER_NOW, nanosecs = 0 }
  local snapshots, timeouts = {}, {}
  local seen = { config = {} }
  local step = 0
  local function advance_clock(ms)
    clock.nanosecs = clock.nanosecs + ms * LIST_PICKER_NANOS_PER_MS
    while clock.nanosecs >= LIST_PICKER_NANOS_PER_SEC do
      clock.nanosecs = clock.nanosecs - LIST_PICKER_NANOS_PER_SEC
      clock.secs = clock.secs + 1
    end
  end
  makima.time.now = function()
    return { secs = clock.secs, nanosecs = clock.nanosecs }
  end
  makima.ui.buf = function()
    return {
      set_lines = function(_, value)
        snapshots[#snapshots + 1] = value
      end,
    }
  end
  makima.ui.open_win = function(_, win_opts)
    seen.opened = win_opts
    return {
      width = 80,
      height = 20,
      set_config = function(_, config)
        for key, value in pairs(config) do
          seen.config[key] = value
        end
      end,
      set_cursor = function(_, row)
        seen.cursor = row
      end,
      close = function() end,
      recv = function(win, timeout)
        timeouts[#timeouts + 1] = timeout or "blocking"
        step = step + 1
        local event = events[step]
        if type(event) == "function" then
          return event(snapshots[#snapshots], win)
        end
        if type(event) == "table" and event.advance_ms then
          advance_clock(event.advance_ms)
        end
        return event or { type = "close" }
      end,
    }
  end
  local ok, result = pcall(ListPicker.open, items, opts)
  makima.ui.buf, makima.ui.open_win, makima.time.now = originals.buf, originals.open_win, originals.now
  assert(ok, tostring(result))
  return result, snapshots, timeouts, seen
end

local function list_picker_rows(count)
  local items = {}
  for i = 1, count do
    items[i] = { label = "row " .. i, section = i <= 2 and "First" or "Second" }
  end
  return items
end

case("list_picker_opens_with_room_for_every_row", function()
  local _, snapshots, _, seen = list_picker_probe({}, list_picker_rows(5))
  eq(seen.opened.content_rows, #snapshots[1])
end)

case("list_picker_pins_every_row_of_a_wrapped_filter", function()
  local events = { { type = "paste", text = "one\ntwo\nthree" } }
  local _, snapshots, _, seen = list_picker_probe(events, list_picker_rows(5))
  eq(seen.config.reserved_bottom, 3)
  assert(span_text(snapshots[#snapshots][#snapshots[#snapshots]]):find("three", 1, true))
end)

case("list_picker_lays_out_its_rows_for_a_new_width", function()
  local function resize(_, win)
    win.width = 30
    return { type = "resize" }
  end
  local _, snapshots = list_picker_probe({ resize }, list_picker_rows(5))
  eq(makima.ui.display_width(span_text(snapshots[1][2])), 80)
  eq(makima.ui.display_width(span_text(snapshots[#snapshots][2])), 30)
end)

case("list_picker_pages_by_the_height_of_its_window", function()
  local items = {}
  for i = 1, 50 do
    items[i] = "row " .. i
  end
  local _, _, _, seen = list_picker_probe({ { type = "key", key = "pagedown" } }, items)
  eq(seen.cursor, 19)
end)

case("list_picker_live_age_preserves_filter_and_confirmation", function()
  local items = {
    { label = "alpha", age = makima.time.at(LIST_PICKER_NOW - 9) },
    { label = "beta", age = makima.time.at(LIST_PICKER_NOW - 3) },
  }
  local result, snapshots, timeouts = list_picker_probe({
    { type = "paste", text = "alp" },
    { type = "key", key = "ctrl+d" },
    { type = "timeout", advance_ms = 1000 },
    { type = "key", key = "ctrl+d" },
  }, items)
  eq(result.type, "delete")
  eq(result.index, 1, "the filtered original index survives the age refresh")
  assert(span_text(snapshots[#snapshots][1]):find("10s", 1, true), "the age advances without refiltering")
  eq(timeouts[1], 1000, "age polling waits for the next second")
end)

case("list_picker_compound_age_layout", function()
  local ListPicker = require("makima.list_picker")
  local reference = makima.time.at(LIST_PICKER_NOW)
  local age = makima.time.at(LIST_PICKER_NOW - (4 * 86400 + 7 * 3600 + 23 * 60 + 9))
  local items = { { label = "title", detail = "detail", age = age } }
  local wide = ListPicker._render_lines(items, 1, 80, "", reference)
  assert(span_text(wide[1]):find("4d 7h 23m 9s", 1, true), "ordinary width keeps the compound age")
  assert(makima.ui.display_width(span_text(wide[1])) <= 80)
  local narrow = ListPicker._render_lines(items, 1, 19, "", reference)
  assert(span_text(narrow[1]):find("…7h 23m 9s", 1, true), "narrow width elides higher units")
  assert(makima.ui.display_width(span_text(narrow[1])) <= 19)
end)

case("list_picker_age_stays_separated_from_full_label", function()
  local ListPicker = require("makima.list_picker")
  local reference = makima.time.at(LIST_PICKER_NOW)
  local items = { { label = "build-test", age = makima.time.at(LIST_PICKER_NOW - 9) } }
  local lines = ListPicker._render_lines(items, 1, 16, "", reference)
  assert(span_text(lines[1]):find("… 9s", 1, true), "a budget-filling label keeps a gap before the age")
  assert(makima.ui.display_width(span_text(lines[1])) <= 16)
end)

case("list_picker_row_of_unknown_age_is_laid_out_like_the_others", function()
  local ListPicker = require("makima.list_picker")
  local long = string.rep("é", 100)
  local lines = ListPicker._render_lines({
    { label = long, detail = "+3 lines", age = false },
    { label = long, age = false },
  }, 1, 40, "", makima.time.at(LIST_PICKER_NOW))
  assert(span_text(lines[1]):find("é… %+3 lines  $"), "a cut label leaves room for the detail")
  assert(span_text(lines[2]):find("é…%s+$"), "a cut label is marked")
  for _, line in ipairs(lines) do
    eq(makima.ui.display_width(span_text(line)), 40)
  end
end)

local CTRL_D = { type = "key", key = "ctrl+d" }
local ENTER = { type = "key", key = "enter" }

case("list_picker_next_keys_move_like_down", function()
  local next_key = { type = "key", key = "ctrl+r" }
  local opts = { next_keys = { "ctrl+r" } }
  eq(list_picker_probe({ next_key, ENTER }, { "a", "b" }, opts).index, 2)
  eq(list_picker_probe({ next_key, next_key, ENTER }, { "a", "b" }, opts).index, 1, "wraps like down")
end)

case("list_picker_filters_on_filter_text_instead_of_the_label", function()
  local items = {
    { label = "first", filter_text = "first line\nNEEDLE" },
    { label = "needle" },
    { label = "needle", filter_text = "other" },
    { label = "first", filter_text = "first needle", section = "Group" },
  }
  local ListPicker = require("makima.list_picker")
  local _, indices = ListPicker._filter_items(items, "needle")
  eq(table.concat(indices, ","), "1,2,4")
  _, indices = ListPicker._filter_items(items, "group needle")
  eq(table.concat(indices, ","), "4", "the section is searched as well")
end)

case("list_picker_on_delete_drops_the_row_and_keeps_the_filter", function()
  local items = { "other", "match a", "match b", "match c" }
  local deleted = {}
  local result, snapshots = list_picker_probe(
    { { type = "paste", text = "match" }, { type = "key", key = "down" }, CTRL_D, CTRL_D, ENTER },
    items,
    {
      on_delete = function(index)
        deleted[#deleted + 1] = items[index]
        return true
      end,
    }
  )
  eq(table.concat(deleted, ","), "match b")
  eq(result.type, "choice")
  eq(items[result.index], "match c", "the cursor stays where the deleted row was")
  local last = {}
  for i, line in ipairs(snapshots[#snapshots]) do
    last[i] = span_text(line):match("^%s*(.-)%s*$")
  end
  eq(table.concat(last, "|"), "match a|match c|❯ match")
end)

-- Presses {gaps} ms apart, each measured from the press before it.
local function delete_presses(gaps)
  local presses = {}
  for i, gap in ipairs(gaps) do
    presses[i] = { type = "key", key = "ctrl+d", advance_ms = gap }
  end
  return presses
end

local function rows_left_after(gaps)
  local items = { "a", "b", "c", "d" }
  list_picker_probe(delete_presses(gaps), items, {
    on_delete = function()
      return true
    end,
  })
  return table.concat(items, ",")
end

case("list_picker_held_delete_key_deletes_one_row", function()
  eq(rows_left_after({ 0, 500, 30, 30, 30, 30, 30 }), "b,c,d", "held from the first press")
  eq(rows_left_after({ 0, 200, 500, 30, 30, 30, 30 }), "b,c,d", "held from the press that deletes")
  eq(rows_left_after({ 0, 500, 30, 30, 1000 }), "b,c,d", "the next row is not armed when the key is let go")
end)

case("list_picker_second_delete_is_as_quick_as_the_first", function()
  eq(rows_left_after({ 0, 150, 150, 150 }), "c,d")
  eq(rows_left_after({ 0, 500, 30, 30, 1000, 150 }), "c,d", "also after the key was held")
end)

case("list_picker_delete_waits_through_a_new_size", function()
  local items = { "a", "b" }
  local resize = { type = "resize", width = 60, height = 10 }
  list_picker_probe({ CTRL_D, resize, CTRL_D, ENTER }, items, {
    on_delete = function()
      return true
    end,
  })
  eq(table.concat(items, ","), "b")
end)

case("list_picker_on_delete_can_refuse", function()
  local items = { "kept" }
  local result = list_picker_probe({ CTRL_D, CTRL_D, ENTER }, items, {
    on_delete = function()
      return false
    end,
  })
  eq(result.type, "choice")
  eq(#items, 1)
end)

case("list_picker_closes_once_every_item_is_deleted", function()
  local function still_open()
    error("the picker waits for a key with no item left")
  end
  local result = list_picker_probe({ CTRL_D, CTRL_D, still_open }, { "only" }, {
    on_delete = function()
      return true
    end,
  })
  eq(result.type, "close")
end)

case("list_picker_static_items_keep_blocking_recv", function()
  local _, _, timeouts = list_picker_probe({
    { type = "close" },
  }, { "alpha", "beta" })
  eq(#timeouts, 1)
  eq(timeouts[1], "blocking", "static pickers still block without an age poll")
end)

case("output_limits_full_mode_skips_presentation_caps", function()
  local output_limits = require("makima.output_limits")
  local full = {
    output_mode = function()
      return "full"
    end,
  }
  local lines, bytes = output_limits.resolve({ max_output_lines = 5, max_output_bytes = 10 }, full)
  eq(lines, nil, "full mode has no line cap")
  eq(bytes, nil, "full mode has no byte cap")
  eq(output_limits.line_bytes(full), nil, "full mode has no line-byte cap")
end)

case("output_limits_compact_mode_applies_model_caps", function()
  local output_limits = require("makima.output_limits")
  local compact = {
    output_mode = function()
      return "compact"
    end,
    config = function(_, name, default)
      return ({ max_line_bytes = 120, max_output_lines = 7 })[name] or default
    end,
  }
  local lines, bytes = output_limits.resolve({ max_output_bytes = 10 }, compact)
  eq(lines, 7, "agent-wide line cap")
  eq(bytes, 10, "tool byte override")
  eq(output_limits.line_bytes(compact), 120, "agent-wide line-byte cap")
end)

local function collect(max_lines, max_bytes, lines, ctx)
  local collector = require("makima.output_limits").collector(max_lines, max_bytes, ctx)
  for _, line in ipairs(lines) do
    collector:append(line)
  end
  return collector
end

-- A ctx whose offload log keeps its writes in memory, {limit} bytes of them
-- at most. {close_err} fails its close.
local function log_ctx(err, close_err, limit)
  local log = { path = "/offload/log.txt", written = {}, saved_bytes = 0, closed = false }
  function log:write(text)
    self.written[#self.written + 1] = text
    self.saved_bytes = math.min(self.saved_bytes + #text, limit or math.huge)
    return true
  end
  function log:close()
    self.closed = true
    if close_err then
      return nil, close_err
    end
    return true
  end
  local ctx = {}
  function ctx:output_hooked()
    return false
  end
  function ctx:offload_log()
    if err then
      return nil, err
    end
    return log
  end
  return ctx, log
end

case("collector_keeps_every_line_while_it_fits", function()
  local collector = collect(3, 1000, { "a", "b", "c" })
  eq(collector:result(), "a\nb\nc")
  assert(not collector:truncated(), "three lines fit three")
end)

local INSPECTION_ADVICE = "; inspect with read or grep; use bash for long lines"

-- Lines the marker takes with the blank line on each side of it.
local MARKER_LINES = 3

case("collector_keeps_head_and_tail_and_counts_the_drop", function()
  local collector = collect(4 + MARKER_LINES, 1000, { "a", "b", "c", "d", "e", "f", "g", "h" })
  eq(collector:result(), "a\nb\n\n[truncated 4 lines, 9 bytes]\n\ng\nh")
end)

case("collector_tail_drops_lines_over_its_byte_budget", function()
  local collector = collect(1000, 60, { "a", string.rep("x", 50), "b", string.rep("y", 50), "c" })
  eq(collector:result(), "a\n\n[truncated 3 lines, 105 bytes]\n\nc")
end)

local function held_bytes(collector)
  local held = 0
  for _, lines in ipairs({ collector.lines or {}, collector.head or {}, collector.tail or {} }) do
    for _, line in pairs(lines) do
      held = held + #line
    end
  end
  return held
end

case("collector_retention_stays_within_limits", function()
  local max_bytes = 500
  local collector = require("makima.output_limits").collector(20, max_bytes)
  for i = 1, 5000 do
    collector:append(string.rep(string.char(97 + i % 26), i % 9 == 1 and 900 or (i * 7) % 40))
    assert(held_bytes(collector) <= max_bytes, held_bytes(collector) .. " bytes held after line " .. i)
  end
end)

case("collector_lets_go_of_lines_that_leave_the_tail", function()
  local max_bytes = 500
  local collector = require("makima.output_limits").collector(1000, max_bytes)
  for i = 1, 100 do
    collector:append(string.rep("x", 100))
    assert(held_bytes(collector) <= max_bytes, held_bytes(collector) .. " bytes held after line " .. i)
  end
end)

case("collector_takes_a_line_limit_below_zero", function()
  for _, max_lines in ipairs({ 0, -1, -2 }) do
    local collector = require("makima.output_limits").collector(max_lines, 500)
    for i = 1, 5 do
      collector:append(tostring(i))
    end
    eq(collector:result(), "[truncated 5 lines, 9 bytes]", max_lines .. " lines")
  end
end)

case("collector_gives_a_single_long_line_the_whole_budget", function()
  local max_bytes = 200
  local result = collect(1000, max_bytes, { string.rep("q", 500) }):result()
  local kept, marker = result:match("^(q+)%[line cut: first %d+ of 500 bytes%]\n\n(.*)$")
  assert(kept, result)
  eq(marker, "[truncated " .. 500 - #kept .. " bytes]")
  assert(#kept > max_bytes / 2, #kept .. " bytes kept")
  eq(makima.text.truncation_marker(result:match("^[^\n]*")), "preview")
end)

case("collector_keeps_the_end_of_a_long_last_line", function()
  local json = string.rep("x", 500) .. "the end"
  local result = collect(1000, 200, { "status", json }):result()
  local kept = result:match("^status\n\n%[truncated %d+ bytes%]\n\n(x+the end)%[line cut: last %d+ of 507 bytes%]$")
  assert(kept, result)
  assert(result:find("last " .. #kept .. " of", 1, true), result)
  assert(result:find("[truncated " .. #json + 1 - #kept .. " bytes]", 1, true), result)
  eq(makima.text.truncation_marker(result:match("[^\n]*$")), "preview")
end)

case("collector_cuts_a_first_and_a_last_line_that_are_long", function()
  local result = collect(1000, 300, { string.rep("a", 400), "mid", string.rep("z", 400) }):result()
  assert(
    result:match("^a+%[line cut: first %d+ of 400 bytes%]\n\n%[truncated 1 lines, %d+ bytes%]\n\nz+%[line cut: last"),
    result
  )
end)

-- The reader skipped the end of such a line, so its start is all there is.
case("collector_keeps_the_start_of_a_last_line_the_reader_cut", function()
  local collector = collect(1000, 200, { "status" })
  local bytes = collector.max_line_bytes + 600
  collector:append(string.rep("x", collector.max_line_bytes) .. "...", bytes)
  local kept = collector:result():match("\n\n(x+)%[line cut: first %d+ of " .. bytes .. " bytes%]$")
  assert(kept, collector:result())
  assert(collector:result():find("[truncated " .. bytes + 1 - #kept .. " bytes]", 1, true), collector:result())
end)

-- The reader replaces a byte that is not UTF-8 with three, so a whole line can
-- be longer than the length the reader read.
case("collector_shows_a_line_with_replaced_bytes_whole", function()
  local collector = require("makima.output_limits").collector(5, 1000)
  for _, line in ipairs({ "\u{fffd}a", "b", "c", "d", "e", "\u{fffd}z" }) do
    collector:append(line, utf8.len(line))
  end
  eq(collector:result(), "\u{fffd}a\n\n[truncated 4 lines, 9 bytes]\n\n\u{fffd}z")
end)

case("collector_reply_stays_within_its_limits", function()
  local trailer = "Exit code: 3"
  local shapes = {
    many = { 60, 6 },
    long = { 7, 900 },
    one = { 1, 5000 },
    two = { 2, 700 },
  }
  for name, shape in pairs(shapes) do
    for _, max_lines in ipairs({ 2, 3, 4, 5, 8, 2000 }) do
      for max_bytes = 140, 280 do
        local lines = {}
        for i = 1, shape[1] do
          lines[i] = string.rep("é", shape[2] // 2) .. i
        end
        local collector = collect(max_lines, max_bytes, lines, (log_ctx()))
        local output, limits = collector:reply(trailer)
        local where = ("%s, %d lines, %d bytes: %s"):format(name, max_lines, max_bytes, output)
        eq(limits, nil, where)
        assert(#output <= max_bytes, where)
        assert(select(2, output:gsub("\n", "")) + 1 <= max_lines, where)
        assert(utf8.len(output), "a cut split a character: " .. where)
        assert(not output:find(" 0 of ", 1, true), "a cut line shows nothing: " .. where)
        eq(output:sub(-#trailer - 1), "\n" .. trailer, where)
      end
    end
  end
end)

case("collector_shows_the_head_when_a_tail_does_not_fit", function()
  eq(collect(3, 1000, { "a", "b", "c", "d" }):result(), "a\n\n[truncated 3 lines, 6 bytes]")
end)

case("collector_zero_line_budget_keeps_only_the_marker", function()
  eq(collect(0, 1000, { "a", "b" }):result(), "[truncated 2 lines, 3 bytes]")
end)

case("collector_full_mode_caps_lines", function()
  local output_limits = require("makima.output_limits")
  local collector = output_limits.collector(nil, nil)
  for _ = 1, output_limits.FULL_OUTPUT_MAX_LINES + 1 do
    collector:append("")
  end
  assert(collector:truncated(), "full mode stops at its line ceiling")
end)

case("collector_logs_every_line_once_it_cuts", function()
  local ctx, log = log_ctx()
  local lines = { "a", "b", "c", "d", "e" }
  local collector = collect(#lines, 1000, lines, ctx)
  eq(#log.written, 0, "no log while the output fits")
  collector:append("f")
  collector:append("g")
  collector:close()
  eq(table.concat(log.written), "a\nb\nc\nd\ne\nf\ng\n")
  assert(log.closed, "close closes the log")
  eq(
    collector:result(),
    "a\n\n[truncated 5 lines, 11 bytes; full output in " .. log.path .. INSPECTION_ADVICE .. "]\n\ng"
  )
end)

-- What the marker says about the log after seven bytes of output.
local function log_note(ctx)
  local collector = collect(1, 1000, { "aaa", "bbb" }, ctx)
  collector:close()
  return collector:result():match("^%[truncated 2 lines, 7 bytes; (.*)%]$")
end

local QUOTA_ERR = "session offload quota reached"

case("collector_names_a_complete_log", function()
  eq(log_note((log_ctx())), "full output in /offload/log.txt" .. INSPECTION_ADVICE)
end)

case("collector_counts_what_a_cut_log_misses", function()
  eq(
    log_note((log_ctx(nil, nil, 5))),
    "5 bytes of the output saved to /offload/log.txt, 3 bytes not saved" .. INSPECTION_ADVICE
  )
end)

case("collector_counts_what_a_failed_log_misses", function()
  eq(
    log_note((log_ctx(nil, QUOTA_ERR, 5))),
    "5 bytes of the output saved to /offload/log.txt, 3 bytes not saved (" .. QUOTA_ERR .. ")" .. INSPECTION_ADVICE
  )
end)

case("collector_calls_a_log_with_replaced_bytes_complete", function()
  local collector = require("makima.output_limits").collector(1, 1000, (log_ctx()))
  for _, line in ipairs({ "\u{fffd}", "\u{fffd}" }) do
    collector:append(line, utf8.len(line))
  end
  assert(collector:result():find("; full output in ", 1, true), collector:result())
end)

case("collector_names_no_file_when_nothing_was_saved", function()
  eq(log_note((log_ctx(nil, QUOTA_ERR, 0))), "full output not saved: " .. QUOTA_ERR)
end)

case("collector_names_a_log_it_could_not_open", function()
  local err = "no offload store"
  local collector = collect(1, 1000, { "a", "b" }, log_ctx(err))
  eq(collector:result(), "[truncated 2 lines, 3 bytes; full output not saved: " .. err .. "]")
end)

case("collector_keeps_everything_for_an_output_hook", function()
  local ctx, log = log_ctx()
  function ctx:output_hooked()
    return true
  end
  local collector = collect(2, 3, { "aaaa", "bbbb", "cccc" }, ctx)
  local output, limits = collector:reply("trailer")
  eq(output, "aaaa\nbbbb\ncccc")
  eq(limits.max_lines, 2, "the host limits what the hook returns")
  eq(limits.max_bytes, 3)
  eq(limits.trailer, "trailer")
  eq(collector.max_line_bytes, nil, "the hook gets its lines whole")
  eq(#log.written, 0)
end)

local TIMEOUT_MARKER = "[timed out after 30s, output above is partial]"

case("partial_cut_leaves_an_uncut_collector_to_the_host_limits", function()
  local partial = require("makima.partial")
  local reply = partial.cut(partial_view(), collect(5, 1000, { "a", "b" }), "timeout", 30, os.time())
  eq(reply.llm_output, "a\nb")
  eq(reply.output_limits.trailer, TIMEOUT_MARKER)
  eq(reply.output_limits.max_lines, 5)
end)

case("partial_cut_appends_the_marker_to_a_cut_collector", function()
  local partial = require("makima.partial")
  local collector = collect(6, 1000, { "a", "b", "c", "d", "e", "f", "g" })
  local reply = partial.cut(partial_view(), collector, "timeout", 30, os.time())
  eq(reply.llm_output, "a\n\n[truncated 5 lines, 11 bytes]\n\ng\n" .. TIMEOUT_MARKER)
  eq(reply.output_limits, nil, "limiting it again would save the cut text")
end)

case("partial_cut_of_an_empty_collector_claims_no_output", function()
  local partial = require("makima.partial")
  local reply = partial.cut(partial_view(), collect(5, 1000, {}), "timeout", 30, os.time())
  eq(reply.output_limits.trailer, "[timed out after 30s, no output before the cut]")
end)

case("reference_chip_draws_the_prefix_and_the_value_as_two_parts", function()
  local render = require("makima.reference_chip").renderer("skill")
  local drawn = render({ prefix = "skill", value = "rev" })
  eq(drawn.text, "@skill:rev")
  eq(drawn.chip, true)
  eq(drawn.spans[1][1], "skill")
  eq(drawn.spans[1][2], "completion.skill")
  eq(drawn.spans[2][1], "rev")
end)

case("reference_chip_quotes_a_value_as_the_popup_writes_it", function()
  local render = require("makima.reference_chip").renderer("model")
  eq(render({ prefix = "model", value = 'a "b"' }).text, '@model:"a \\"b\\""')
end)

if #failures > 0 then
  error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
end
