local QuestionHelpers = require("question_helpers")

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

-- Runs {fn} against a buf that records the rendered lines and replays clicks.
local function with_mock_ui(fn)
  local original = { buf = makima.ui.buf, markdown = makima.ui.markdown }
  local lines, handlers = {}, {}
  local buf = {
    set_lines = function(_, new_lines)
      lines = new_lines
    end,
    get_lines = function()
      return lines
    end,
    on = function(_, event, handler)
      handlers[event] = handler
    end,
    emit = function(_, event, ev)
      handlers[event](ev)
    end,
  }
  makima.ui.buf = function()
    return buf
  end
  makima.ui.markdown = function(text, _width)
    return { { { text, "" } } }
  end
  local ok, err = pcall(fn, buf)
  makima.ui.buf = original.buf
  makima.ui.markdown = original.markdown
  if not ok then
    error(err)
  end
end

-- The questions sit in the tool input right above the result, so the output
-- labels the picks by header instead of echoing the question text back.
case("format_answers_labels_picks_by_header", function()
  for _, c in ipairs({
    {
      questions = {
        { question = "Which breakfast items?", header = "Breakfast" },
        { question = "Sweet or savory?", header = "Taste" },
        { question = "Anything else?", header = "" },
      },
      answers = { { "Eggs", "Coffee" }, { "Savory" } },
      want = "Breakfast: Eggs, Coffee\nTaste: Savory\nQ3: (no answer)",
    },
    {
      questions = { { question = "Q", header = "" } },
      answers = { { "a\nb" } },
      want = "Q1: a\nb",
    },
    { questions = {}, answers = {}, want = "" },
  }) do
    eq(QuestionHelpers.format_answers(c.questions, c.answers), c.want)
  end
end)

case("truncate_text_returns_empty_head_when_narrower_than_glyph", function()
  local t = makima.ui.truncate_text("你好", 1)
  eq(t.head, "")
  eq(t.tail, "你好")
  local t2 = makima.ui.truncate_text("你a", 1)
  eq(t2.head, "")
  eq(t2.tail, "你a")
end)

case("truncate_text_zero_width_returns_empty", function()
  local t = makima.ui.truncate_text("abc", 0)
  eq(t.head, "")
  eq(t.tail, "abc")
  local empty = makima.ui.truncate_text("", 5)
  eq(empty.head, "")
  eq(empty.tail, "")
end)

local function find_span_containing(lines, text)
  for _, line in ipairs(lines) do
    for _, span in ipairs(line) do
      if span[1]:find(text, 1, true) then
        return span
      end
    end
  end
end

-- Line index of the first line holding {text}. It doubles as the click row,
-- since the card never leaves a raw newline inside a span.
local function find_row(lines, text)
  for i, line in ipairs(lines) do
    if find_span_containing({ line }, text) then
      return i
    end
  end
end

local MULTILINE_CUSTOM = "first custom line\nsecond custom line"
local EXPAND_DESC = "Expanded reasoning."
local PICKED_STYLE = "success"
local CARD_LINES = 100
local TIGHT_LINES = 2
local ONE_OVER_LINES = 3
local EXPAND_NOTICE = "click to expand"

local function card_opts(max_lines)
  return { width = 80, max_lines = max_lines or CARD_LINES, keep = "head" }
end

local function two_option_question()
  return { { question = "Pick one", options = { { label = "Yes" }, { label = "No" } } } }
end

-- Every row is permanent scrollback, so only what the user picked earns one.
case("render_card_shows_only_the_picked_answers", function()
  for _, c in ipairs({
    { name = "picked option", answers = { { "Yes" } }, shown = "Yes", hidden = "No", style = PICKED_STYLE },
    { name = "custom answer", answers = { { "typed by hand" } }, shown = "typed by hand", style = PICKED_STYLE },
    { name = "skipped question", answers = { {} }, shown = "(no answer)", hidden = "Yes" },
    { name = "dismissed form", answers = nil, shown = "Dismissed by user", hidden = "Yes" },
  }) do
    with_mock_ui(function(buf)
      QuestionHelpers.render_card(two_option_question(), c.answers, card_opts())
      local lines = buf.get_lines()
      local span = find_span_containing(lines, c.shown)
      assert(span, c.name .. ": " .. c.shown .. " must be present")
      if c.style then
        eq(span[2], c.style, c.name .. ": picked answers must stand out")
      end
      if c.hidden then
        assert(not find_span_containing(lines, c.hidden), c.name .. ": " .. c.hidden .. " must not take a row")
      end
    end)
  end
end)

case("render_card_click_toggles_the_option_description", function()
  with_mock_ui(function(buf)
    local questions = {
      { question = "Pick one", options = { { label = "Yes", description = EXPAND_DESC } } },
    }
    QuestionHelpers.render_card(questions, { { "Yes" } }, card_opts())
    assert(not find_span_containing(buf.get_lines(), EXPAND_DESC), "description must be hidden by default")
    local row = find_row(buf.get_lines(), "Yes")
    assert(row, "answer row must exist")
    buf:emit("click", { row = row })
    assert(find_span_containing(buf.get_lines(), EXPAND_DESC), "click must expand the description")
    buf:emit("click", { row = row })
    assert(not find_span_containing(buf.get_lines(), EXPAND_DESC), "second click must collapse it back")
  end)
end)

case("render_card_splits_a_multiline_answer_into_one_row_each", function()
  with_mock_ui(function(buf)
    local questions = {
      { question = "Question one", options = { { label = "Alpha" } } },
      { question = "Question two", options = { { label = "Gamma", description = EXPAND_DESC } } },
    }
    QuestionHelpers.render_card(questions, { { "Alpha", MULTILINE_CUSTOM }, { "Gamma" } }, card_opts())
    for _, line in ipairs(buf.get_lines()) do
      for _, span in ipairs(line) do
        assert(not span[1]:find("\n", 1, true), "a raw newline would shift every click row below it")
      end
    end
    assert(find_span_containing(buf.get_lines(), "second custom line"), "every line of the answer must show")
    local row = find_row(buf.get_lines(), "Gamma")
    assert(row, "the answer below the multiline one must exist")
    buf:emit("click", { row = row })
    assert(find_span_containing(buf.get_lines(), EXPAND_DESC), "rows below a multiline answer stay clickable")
  end)
end)

case("render_card_truncates_to_max_lines_and_the_notice_expands_it", function()
  with_mock_ui(function(buf)
    local questions = {
      { question = "Question one", options = { { label = "Alpha" } } },
      { question = "Question two", options = { { label = "Gamma" } } },
    }
    QuestionHelpers.render_card(questions, { { "Alpha" }, { "Gamma" } }, card_opts(TIGHT_LINES))
    local collapsed = buf.get_lines()
    eq(#collapsed, TIGHT_LINES + 1, "collapsed card keeps max_lines rows plus the notice")
    assert(not find_span_containing(collapsed, "Question two"), "rows past the cap must be hidden")
    buf:emit("click", { row = #collapsed })
    assert(find_span_containing(buf.get_lines(), "Question two"), "clicking the notice must reveal the rest")
  end)
end)

-- One row over the cap is drawn as itself rather than as a notice, so it stays
-- the answer's own click target instead of silently toggling nothing.
case("render_card_keeps_a_lone_hidden_row_clickable", function()
  with_mock_ui(function(buf)
    local questions = {
      { question = "Pick one", options = { { label = "Gamma", description = EXPAND_DESC } } },
    }
    QuestionHelpers.render_card(questions, { { "Alpha", "Beta", "Gamma" } }, card_opts(ONE_OVER_LINES))
    eq(#buf.get_lines(), ONE_OVER_LINES + 1, "the single hidden row takes the notice's place")
    buf:emit("click", { row = ONE_OVER_LINES + 1 })
    assert(find_span_containing(buf.get_lines(), EXPAND_NOTICE), "opening the description grew the card past the cap")
    buf:emit("click", { row = #buf.get_lines() })
    assert(find_span_containing(buf.get_lines(), EXPAND_DESC), "expanding the card shows the opened description")
  end)
end)

case("view_opts_honors_a_generous_line_limit_and_floors_a_tight_one", function()
  local function ctx(tool_output_lines)
    return {
      tool_output_lines = function()
        return tool_output_lines
      end,
    }
  end
  local floor = QuestionHelpers.view_opts(ctx(nil)).max_lines
  assert(type(floor) == "number" and floor > 1, "unset limit must fall back to a usable default")
  eq(QuestionHelpers.view_opts(ctx({ other = floor + 5 })).max_lines, floor + 5, "a generous limit is honored")
  eq(QuestionHelpers.view_opts(ctx({ other = 1 })).max_lines, floor, "a limit too tight for a card is floored")
end)

local question_tool
makima.api.register_tool = function(spec)
  question_tool = spec
end
-- The agent's slot, which the ctx of these runs cannot reach.
local kept = {}
makima.state.register = function()
  return {
    get = function()
      return kept.draft
    end,
    set = function(_, _, value)
      kept.draft = value
      return value, 1
    end,
    delete = function()
      kept.draft = nil
      return nil, 1
    end,
  }
end
load_plugin()

local FEEDBACK = "Do not start yet.\nShow me the plan first."
local DISMISSED_OUTPUT = "(question dismissed by user)"

-- Runs the tool with {reply}, the JSON that a client answers the form with (or
-- a function of the questions that the form got, which returns it), and
-- restores its card from the saved state. Returns the output for the model, the
-- live card, the restored one and the questions that the form got.
local OTHER_QUESTIONS = { { question = "C?", header = "c", options = { { label = "c1" } } } }

local function run_question_tool(reply, questions)
  local input = {
    questions = questions or {
      { question = "A?", header = "a", options = { { label = "a1" }, { label = "a2" } } },
      { question = "B?", header = "b", options = { { label = "b1" }, { label = "b2" } } },
    },
  }
  local asked
  local ctx = {
    tool_output_lines = function() end,
    question_mode = function()
      return "elicitation"
    end,
    ask = function(_, questions)
      asked = makima.json.decode(makima.json.encode(questions))
      local answer = type(reply) == "function" and reply(asked) or reply
      return makima.json.decode(makima.json.encode(answer))
    end,
  }
  local output, live, restored
  with_mock_ui(function(buf)
    local function card()
      local rows = {}
      for i, line in ipairs(buf.get_lines()) do
        local parts = {}
        for j, span in ipairs(line) do
          parts[j] = span[1]
        end
        rows[i] = table.concat(parts)
      end
      return table.concat(rows, "\n")
    end
    local result = question_tool.handler(input, ctx)
    output, live = result.llm_output, card()
    ctx.state = function()
      return makima.json.decode(makima.json.encode(result.state))
    end
    question_tool.restore(input, output, false, ctx)
    restored = card()
  end)
  return output, live, restored, asked
end

case("feedback_reaches_the_model_and_the_card_only_when_given", function()
  local to_model = "\n\nThe user sent this message along with the answers:\n" .. FEEDBACK
  local on_card = "\n\nFeedback: Do not start yet.\n          Show me the plan first."
  for _, c in ipairs({
    { reply = { answers = { { "a1" }, { "b1" } } }, output = "a: a1\nb: b1" },
    {
      reply = { answers = { { "a1" }, { "b1" } }, feedback = FEEDBACK },
      output = "a: a1\nb: b1" .. to_model,
      card = on_card,
    },
    {
      reply = { answers = { {}, {} }, feedback = FEEDBACK },
      output = "a: (no answer)\nb: (no answer)" .. to_model,
      card = on_card,
    },
  }) do
    local output, live, restored = run_question_tool(c.reply)
    eq(output, c.output)
    eq(live:match("\n\nFeedback.*$"), c.card)
    eq(restored, live, "a restored card must look like the live one")
  end
end)

case("a_dismissed_form_keeps_what_was_entered_and_offers_it_again", function()
  kept.draft = nil
  local dismissal = { dismissed = true, answers = { { "a2" }, {} }, feedback = FEEDBACK }
  local output, live, restored = run_question_tool(dismissal)
  eq(output, DISMISSED_OUTPUT, "the model gets no answers the user did not send")
  assert(live:find("Dismissed by user", 1, true) and live:find("✓ a2", 1, true), live)
  eq(restored, live, "a restored card must look like the live one")

  local _, _, _, asked = run_question_tool({ dismissed = true })
  eq(makima.json.encode(asked[1].draft), '["a2"]', "the same questions begin with the draft")
  eq(asked[1].draft_feedback, FEEDBACK, "and with its feedback")
  run_question_tool({ answers = { { "c1" } } }, OTHER_QUESTIONS)
  local _, _, _, still = run_question_tool({ answers = { { "a1" }, { "b1" } } })
  eq(makima.json.encode(still[1].draft), '["a2"]', "neither answerless clients nor other questions use it up")
  local _, _, _, again = run_question_tool({ answers = { { "a1" }, { "b1" } } })
  eq(again[1].draft, nil, "an answer uses the draft up")
end)

case("a_draft_that_was_emptied_is_gone", function()
  kept.draft = nil
  run_question_tool({ dismissed = true, answers = { { "a2" }, {} } })
  run_question_tool({ dismissed = true, answers = { {}, {} } })
  eq(kept.draft, nil)
end)

local REFERENCE = "@model:zai/glm-5"
local EXPANDED = "<model:zai/glm-5>"
local REFUSED = "@model:nope"
local REFUSAL = "unknown model: nope"

-- Stands in for the expanders of {fn}'s run: {REFERENCE} expands, {REFUSED} is
-- refused. Returns the surfaces that were asked for and the notices.
local function with_expanders(fn)
  local original = { expand = makima.api.expand_references, notify = makima.notify }
  local surfaces, notices = {}, {}
  makima.api.expand_references = function(text, opts)
    surfaces[#surfaces + 1] = opts.surface
    if text:find(REFUSED, 1, true) then
      return nil, REFUSAL
    end
    local at = text:find(REFERENCE, 1, true)
    if at then
      text = text:sub(1, at - 1) .. EXPANDED .. text:sub(at + #REFERENCE)
    end
    return text, nil
  end
  makima.notify = function(msg)
    notices[#notices + 1] = msg
  end
  local ok, err = pcall(fn)
  makima.api.expand_references, makima.notify = original.expand, original.notify
  if not ok then
    error(err)
  end
  return surfaces, notices
end

case("references_in_what_was_typed_reach_the_model_expanded", function()
  local output, live, restored
  local surfaces = with_expanders(function()
    local typed = { answers = { { "a1", "use " .. REFERENCE }, { "b1" } }, feedback = REFERENCE }
    output, live, restored = run_question_tool(typed)
  end)
  eq(output, "a: a1, use " .. EXPANDED .. "\nb: b1\n\nThe user sent this message along with the answers:\n" .. EXPANDED)
  assert(live:find("use " .. REFERENCE, 1, true) and not live:find(EXPANDED, 1, true), live)
  eq(restored, live, "the card keeps what was typed")
  eq(table.concat(surfaces, ","), "question,question", "offered labels are not expanded")
end)

case("a_refused_reference_asks_again_with_what_was_typed", function()
  local typed = { answers = { { REFUSED }, { "b1" } }, feedback = FEEDBACK }
  local fixed = { answers = { { REFERENCE }, { "b1" } } }
  local asked_again, output
  local _, notices = with_expanders(function()
    output = run_question_tool(function(questions)
      if questions[1].draft then
        asked_again = questions
        return fixed
      end
      return typed
    end)
  end)
  eq(table.concat(notices, ","), REFUSAL)
  eq(makima.json.encode(asked_again[1].draft), makima.json.encode({ REFUSED }))
  eq(asked_again[1].draft_feedback, FEEDBACK)
  eq(output, "a: " .. EXPANDED .. "\nb: b1")
end)

if #failures > 0 then
  error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
end
