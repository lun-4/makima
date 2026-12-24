local TextInput = require("makima.text_input")
local tool_text = require("makima.tool_text")
local trim = require("makima.lines").trim

local QuestionForm = {}

local MAX_HEIGHT_RATIO = 0.75
local CUSTOM_OPTION = "Type your own answer"
local FEEDBACK_HINT = "Type feedback for the model (optional)"
local CHROME = 3
local DESC_SEP = " — "
local DESC_SEP_WIDTH = 3
local ARROW_PREFIX = "    → "
local ARROW_PREFIX_W = 6
local INPUT_PREFIX = "  ❯ "
local INPUT_PREFIX_W = 4
local SEPARATOR_CHAR = "─"
local TAB_SEPARATOR = "│"
local ELLIPSIS = "…"
local ELLIPSIS_WIDTH = 1
local LABEL_MAX_RATIO = 0.5

local MODE = {
  SELECTING = "selecting",
  EDITING_CUSTOM = "editing_custom",
  CONFIRMING = "confirming",
  EDITING_FEEDBACK = "editing_feedback",
}

local NEWLINE_KEYS = {
  ["alt+enter"] = true,
  ["shift+enter"] = true,
  ["ctrl+enter"] = true,
  ["ctrl+j"] = true,
}

local function display_width(s)
  return makima.ui.display_width(s)
end

local function split_at(s, max_cols)
  local total = display_width(s)
  if total <= max_cols then
    return s, ""
  end
  local t = makima.ui.truncate_text(s, max_cols)
  local head, tail = t.head, t.tail
  -- truncate_text never returns a head wider than max_cols, so a wide glyph
  -- in a too-narrow column yields an empty head. Force-take the first char
  -- here so wrap_spans always makes forward progress.
  if max_cols > 0 and head == "" then
    local next_pos = utf8.offset(s, 2)
    local len = next_pos and next_pos - 1 or #s
    head = s:sub(1, len)
    tail = s:sub(len + 1)
  end
  return head, tail
end

local function wrap_spans(spans, max_width)
  if #spans == 0 then
    return { {} }
  end
  if max_width <= 0 then
    return { spans }
  end

  local lines, current, current_w = {}, {}, 0
  local pending_ws, pending_ws_w = "", 0

  local function flush()
    lines[#lines + 1] = current
    current, current_w = {}, 0
    pending_ws, pending_ws_w = "", 0
  end

  local function push(text, style, width)
    local last = current[#current]
    if last and last[2] == style then
      last[1] = last[1] .. text
    else
      current[#current + 1] = { text, style }
    end
    current_w = current_w + width
  end

  for _, span in ipairs(spans) do
    local style, remaining = span[2], span[1]
    while remaining ~= "" do
      local _, ws_end = remaining:find("^%s+")
      if ws_end then
        if current_w > 0 then
          local ws = remaining:sub(1, ws_end)
          pending_ws = pending_ws .. ws
          pending_ws_w = pending_ws_w + display_width(ws)
        end
        remaining = remaining:sub(ws_end + 1)
      else
        local word_end = remaining:find("%s") or (#remaining + 1)
        local word = remaining:sub(1, word_end - 1)
        remaining = remaining:sub(word_end)
        local word_w = display_width(word)
        if current_w + pending_ws_w + word_w <= max_width then
          if pending_ws_w > 0 then
            push(pending_ws, style, pending_ws_w)
            pending_ws, pending_ws_w = "", 0
          end
          push(word, style, word_w)
        elseif word_w <= max_width then
          flush()
          push(word, style, word_w)
        else
          while word ~= "" do
            if current_w >= max_width then
              flush()
            end
            local avail = max_width - current_w
            local head, tail = split_at(word, avail)
            local head_w = display_width(head)
            if head_w > avail and current_w > 0 then
              flush()
              head, tail = split_at(word, max_width)
              head_w = display_width(head)
            end
            push(head, style, head_w)
            word = tail
          end
        end
      end
    end
  end

  flush()
  return lines
end

local function append_wrapped(lines, spans, max_width, prefix, prefix_style, pad)
  for j, wrapped_line in ipairs(wrap_spans(spans, max_width)) do
    local row = { j == 1 and { prefix, prefix_style } or { pad, "" } }
    for _, sp in ipairs(wrapped_line) do
      row[#row + 1] = sp
    end
    lines[#lines + 1] = row
  end
end

local function has_confirm(state)
  if #state.questions > 1 then
    return true
  end
  return state.questions[1] and state.questions[1].multiple or false
end

local function on_review(state)
  return state.mode == MODE.CONFIRMING or state.mode == MODE.EDITING_FEEDBACK
end

local function initial_state(questions)
  return {
    mode = MODE.SELECTING,
    questions = questions,
    tab = 1,
    cursor = 1,
    answers = {},
    custom_input = TextInput.new(),
    feedback_input = TextInput.new(),
    rendered_questions = { width = nil, by_idx = {} },
  }
end

local function question_md(state, idx, width)
  local cache = state.rendered_questions
  if cache.width ~= width then
    cache.width = width
    cache.by_idx = {}
  end
  local hit = cache.by_idx[idx]
  if hit then
    return hit
  end
  local text = state.questions[idx].question
  local lines = tool_text.markdown_or_plain(text, width)
  cache.by_idx[idx] = lines
  return lines
end

local function is_selected(state, label)
  local ans = state.answers[state.tab]
  if not ans then
    return false
  end
  for _, v in ipairs(ans) do
    if v == label then
      return true
    end
  end
  return false
end

local function is_predefined(q, label)
  for _, opt in ipairs(q.options or {}) do
    if opt.label == label then
      return true
    end
  end
  return false
end

local function find_custom(state, q)
  local ans = state.answers[state.tab]
  if not ans then
    return nil, nil
  end
  for i, v in ipairs(ans) do
    if not is_predefined(q, v) then
      return i, v
    end
  end
  return nil, nil
end

local function toggle_option(state, label)
  local ans = state.answers[state.tab] or {}
  for i, v in ipairs(ans) do
    if v == label then
      table.remove(ans, i)
      state.answers[state.tab] = ans
      return
    end
  end
  ans[#ans + 1] = label
  state.answers[state.tab] = ans
end

local function goto_next_tab(state)
  if state.tab < #state.questions then
    state.tab = state.tab + 1
    state.cursor = 1
    state.mode = MODE.SELECTING
  else
    state.mode = MODE.CONFIRMING
  end
end

local function advance(state)
  if has_confirm(state) then
    goto_next_tab(state)
  else
    state.done = { type = "submit", answers = state.answers }
  end
end

local function handle_selecting(state, key)
  local q = state.questions[state.tab]
  local n = #q.options + 1

  if key == "up" then
    if state.cursor > 1 then
      state.cursor = state.cursor - 1
    end
  elseif key == "down" then
    if state.cursor < n then
      state.cursor = state.cursor + 1
    end
  elseif key == "enter" then
    if state.cursor == n then
      state.mode = MODE.EDITING_CUSTOM
      state.custom_input = TextInput.new()
      local _, existing = find_custom(state, q)
      if existing then
        state.custom_input:insert_text(existing)
      end
    elseif q.multiple then
      toggle_option(state, q.options[state.cursor].label)
    else
      state.answers[state.tab] = { q.options[state.cursor].label }
      advance(state)
    end
  elseif (key == "tab" or key == "right") and has_confirm(state) then
    goto_next_tab(state)
  elseif (key == "shift+tab" or key == "left") and has_confirm(state) then
    if state.tab > 1 then
      state.tab = state.tab - 1
      state.cursor = 1
    end
  elseif key == "esc" or key == "ctrl+c" then
    state.done = { type = "dismiss" }
  end
  return state
end

-- The text field being typed in, if any.
local function focused_input(state)
  if state.mode == MODE.EDITING_CUSTOM then
    return state.custom_input
  elseif state.mode == MODE.EDITING_FEEDBACK then
    return state.feedback_input
  end
end

local function handle_editing(state, key)
  local input = focused_input(state)
  if NEWLINE_KEYS[key] then
    input:handle_key("newline")
  elseif key == "enter" then
    if input:char_before_cursor() == "\\" then
      input:handle_key("backspace")
      input:handle_key("newline")
    elseif on_review(state) then
      state.mode = MODE.CONFIRMING
    else
      local text = input:value()
      text = trim(text)
      local q = state.questions[state.tab]
      if text == "" then
        local ans = state.answers[state.tab]
        local idx = find_custom(state, q)
        if idx then
          table.remove(ans, idx)
          if #ans == 0 then
            state.answers[state.tab] = nil
          end
        end
        state.mode = MODE.SELECTING
      elseif q.multiple then
        local ans = state.answers[state.tab] or {}
        local idx = find_custom(state, q)
        if idx then
          ans[idx] = text
        else
          ans[#ans + 1] = text
        end
        state.answers[state.tab] = ans
        state.mode = MODE.SELECTING
      else
        state.answers[state.tab] = { text }
        state.mode = MODE.SELECTING
        advance(state)
      end
    end
  elseif key == "esc" or (key == "shift+tab" and on_review(state)) then
    -- Unlike a custom answer, feedback keeps its text: the next Enter submits the
    -- form, and nothing would tell the user that their words were dropped.
    state.mode = on_review(state) and MODE.CONFIRMING or MODE.SELECTING
  elseif key == "ctrl+c" then
    state.done = { type = "dismiss" }
  else
    input:handle_key(key)
  end
  return state
end

local function feedback_text(state)
  local text = trim(state.feedback_input:value())
  return text ~= "" and text or nil
end

local function handle_confirming(state, key)
  if key == "enter" then
    state.done = { type = "submit", answers = state.answers, feedback = feedback_text(state) }
  elseif key == "shift+tab" or key == "left" then
    state.tab = #state.questions
    state.cursor = 1
    state.mode = MODE.SELECTING
  elseif key == "esc" or key == "ctrl+c" then
    state.done = { type = "dismiss" }
  elseif key == "tab" or key == "down" or state.feedback_input:handle_key(key) ~= TextInput.Result.IGNORED then
    -- Typing opens the field, so that Enter never submits without the text just typed.
    state.mode = MODE.EDITING_FEEDBACK
  end
  return state
end

local function handle_key(state, key)
  if state.mode == MODE.SELECTING then
    return handle_selecting(state, key)
  elseif state.mode == MODE.CONFIRMING then
    return handle_confirming(state, key)
  end
  return handle_editing(state, key)
end

local function handle_paste(state, text)
  if state.mode == MODE.CONFIRMING then
    state.mode = MODE.EDITING_FEEDBACK
  end
  local input = focused_input(state)
  if input then
    input:insert_text(text)
  end
  return state
end

-- Shows the {active} tab and the neighbours that fit in {width} with it, the
-- next one first. An ellipsis stands in for the tabs hidden on each side.
local function fit_tabs(tabs, ranges, active, width)
  local function fits(from, to)
    local ellipses = (from > 1 and ELLIPSIS_WIDTH or 0) + (to < #tabs and ELLIPSIS_WIDTH or 0)
    return from >= 1 and to <= #tabs and ranges[to].last - ranges[from].first + 1 + ellipses <= width
  end
  local first, last = active, active
  for _ = 1, #tabs do
    last = fits(first, last + 1) and last + 1 or last
    first = fits(first - 1, last) and first - 1 or first
  end

  local spans = {}
  local shift = ranges[first].first - 1
  if first > 1 then
    spans[1] = { ELLIPSIS, "dim" }
    shift = shift - ELLIPSIS_WIDTH
  end
  for i = first, last do
    spans[#spans + 1] = tabs[i]
    if i < #tabs then
      spans[#spans + 1] = { i < last and TAB_SEPARATOR or ELLIPSIS, "dim" }
    end
    ranges[i].first = ranges[i].first - shift
    ranges[i].last = ranges[i].last - shift
  end
  return spans, table.move(ranges, first, last, 1, {})
end

local function render_tab_bar(state, width)
  local active = on_review(state) and #state.questions + 1 or state.tab
  local tabs, ranges = {}, {}
  local col = 1
  for i, q in ipairs(state.questions) do
    local label = q.header ~= "" and q.header or ("Q" .. i)
    local answered = state.answers[i] and #state.answers[i] > 0
    if i == active then
      -- The active tab is never hidden, so a label wider than the form is cut.
      local max_cells = math.max(0, width - 2 * ELLIPSIS_WIDTH)
      tabs[i] = { split_at(" " .. label .. " ", max_cells), "active" }
    elseif answered then
      tabs[i] = { " " .. label .. " ✓ ", "success" }
    else
      tabs[i] = { " " .. label .. " ", "dim" }
    end
    local cells = display_width(tabs[i][1])
    ranges[i] = { first = col, last = col + cells - 1, tab = i }
    col = col + cells + display_width(TAB_SEPARATOR)
  end
  local confirm_label = " Review "
  tabs[#tabs + 1] = { confirm_label, active > #state.questions and "active" or "dim" }
  ranges[#ranges + 1] = { first = col, last = col + display_width(confirm_label) - 1, review = true }
  return fit_tabs(tabs, ranges, active, width)
end

local function separator_row(width)
  local n = math.max(0, width - 1)
  return { { string.rep(SEPARATOR_CHAR, n), "dim" } }
end

local function render_option_rows(pointer, chk, chk_style, label, lbl_style, desc, usable)
  local label_col_max = math.floor(usable * LABEL_MAX_RATIO)
  local prefix_w = display_width(pointer) + display_width(chk)
  local label_text_max = label_col_max - prefix_w
  local rows = {}
  local label_w = display_width(label)
  local has_desc = desc and desc ~= ""

  if has_desc and label_w > label_text_max then
    local label_lines = wrap_spans({ { label, lbl_style } }, label_text_max)
    local desc_max = usable - label_col_max - DESC_SEP_WIDTH
    local desc_lines = wrap_spans({ { desc, "dim" } }, desc_max)

    local first = { { pointer, "dim" }, { chk, chk_style } }
    local first_label_w = 0
    for _, sp in ipairs(label_lines[1]) do
      first[#first + 1] = sp
      first_label_w = first_label_w + display_width(sp[1])
    end
    local gap = label_col_max - prefix_w - first_label_w
    if gap > 0 then
      first[#first + 1] = { string.rep(" ", gap), "" }
    end
    first[#first + 1] = { DESC_SEP, "dim" }
    for _, sp in ipairs(desc_lines[1]) do
      first[#first + 1] = sp
    end
    rows[#rows + 1] = first

    local n = math.max(#label_lines, #desc_lines)
    local indent = string.rep(" ", prefix_w)
    for j = 2, n do
      local row = { { indent, "" } }
      local lw = 0
      if label_lines[j] then
        for _, sp in ipairs(label_lines[j]) do
          row[#row + 1] = sp
          lw = lw + display_width(sp[1])
        end
      end
      if desc_lines[j] then
        local col_gap = label_col_max - prefix_w - lw + DESC_SEP_WIDTH
        if col_gap > 0 then
          row[#row + 1] = { string.rep(" ", col_gap), "" }
        end
        for _, sp in ipairs(desc_lines[j]) do
          row[#row + 1] = sp
        end
      end
      rows[#rows + 1] = row
    end
  else
    local first = { { pointer, "dim" }, { chk, chk_style }, { label, lbl_style } }
    if has_desc then
      local desc_prefix_w = prefix_w + label_w + DESC_SEP_WIDTH
      local desc_lines = wrap_spans({ { desc, "dim" } }, usable - desc_prefix_w)
      first[#first + 1] = { DESC_SEP, "dim" }
      for _, sp in ipairs(desc_lines[1]) do
        first[#first + 1] = sp
      end
      rows[#rows + 1] = first
      local pad = string.rep(" ", desc_prefix_w)
      for j = 2, #desc_lines do
        local row = { { pad, "" } }
        for _, sp in ipairs(desc_lines[j]) do
          row[#row + 1] = sp
        end
        rows[#rows + 1] = row
      end
    else
      rows[#rows + 1] = first
    end
  end

  return rows
end

-- Appends {input} as the field being typed in. Returns the row of its caret.
local function append_input(lines, row_actions, input, width)
  local r = input:render(INPUT_PREFIX, INPUT_PREFIX_W, width)
  local caret_row = #lines + r.cursor_row
  for i, ln in ipairs(r.lines) do
    lines[#lines + 1] = ln
    row_actions[#lines] = { input = r, input_row = i }
  end
  return caret_row
end

local function render_selecting(state, width)
  local lines = {}
  local row_actions = {}
  local focus_row = 1
  local reserved_top = 0
  local usable = width - 1
  local q = state.questions[state.tab]

  if has_confirm(state) then
    local tabs, ranges = render_tab_bar(state, width)
    lines[#lines + 1] = tabs
    row_actions[1] = { tabs = ranges }
    lines[#lines + 1] = {}
    reserved_top = 2
  end

  for _, md_line in ipairs(question_md(state, state.tab, usable)) do
    append_wrapped(lines, md_line, usable, " ", "", " ")
  end
  lines[#lines + 1] = { { q.multiple and "  (multiple answers)" or "  (single answer)", "dim" } }
  lines[#lines + 1] = {}

  local opts = q.options or {}
  for i, opt in ipairs(opts) do
    local is_cur = (i == state.cursor)
    local checked = is_selected(state, opt.label)
    local pointer = is_cur and "▸ " or "  "
    local chk = checked and (q.multiple and "✓ " or "● ") or (q.multiple and "  " or "○ ")
    local opt_rows = render_option_rows(
      pointer,
      chk,
      checked and "success" or "",
      opt.label,
      is_cur and "active" or "",
      opt.description,
      usable
    )
    for _, row in ipairs(opt_rows) do
      lines[#lines + 1] = row
      row_actions[#lines] = { cursor = i }
    end
    if is_cur then
      focus_row = #lines
    end

    if i < #opts then
      lines[#lines + 1] = separator_row(width)
    end
  end

  if #opts > 0 then
    lines[#lines + 1] = separator_row(width)
  end

  local custom_cur = (state.cursor == #opts + 1)
  local _, custom_text = find_custom(state, q)
  local custom_checked = custom_text ~= nil

  if state.mode == MODE.EDITING_CUSTOM then
    focus_row = append_input(lines, row_actions, state.custom_input, usable)
  else
    local cptr = custom_cur and "▸ " or "  "
    local cchk = custom_checked and (q.multiple and "✓ " or "● ") or (q.multiple and "  " or "○ ")
    local custom_desc = custom_checked and custom_text or nil
    local custom_rows = render_option_rows(
      cptr,
      cchk,
      custom_checked and "success" or "",
      CUSTOM_OPTION,
      custom_cur and "active" or "",
      custom_desc,
      usable
    )
    for _, row in ipairs(custom_rows) do
      lines[#lines + 1] = row
      row_actions[#lines] = { cursor = #opts + 1 }
    end

    if custom_cur then
      focus_row = #lines + 1
    end
  end

  lines[#lines + 1] = {}

  local footer
  if state.mode == MODE.EDITING_CUSTOM then
    footer = { { "Enter", "submit" }, { "Shift+Enter", "newline" }, { "Esc", "back" } }
  elseif q.multiple then
    footer = { { "Enter", "toggle" }, { "Tab", "next" }, { "Esc", "dismiss" } }
  else
    footer = { { "Enter", "submit" }, { "Tab", "next" }, { "Esc", "dismiss" } }
  end

  if state.mode ~= MODE.EDITING_CUSTOM then
    if not has_confirm(state) then
      table.remove(footer, 2)
    elseif state.tab > 1 then
      table.insert(footer, #footer, { "Shift+Tab", "back" })
    end
  end

  return {
    lines = lines,
    focus_row = focus_row,
    reserved_top = reserved_top,
    footer = footer,
    row_actions = row_actions,
  }
end

-- Appends the feedback field. Returns the row to keep in view.
local function append_feedback(state, lines, row_actions, width)
  if state.mode == MODE.EDITING_FEEDBACK then
    return append_input(lines, row_actions, state.feedback_input, width)
  end
  local text = feedback_text(state)
  local pad = string.rep(" ", INPUT_PREFIX_W)
  local first = #lines + 1
  for i, line in ipairs(makima.split(text or FEEDBACK_HINT, "\n")) do
    local spans = { { line, text and "success" or "dim" } }
    append_wrapped(lines, spans, width - INPUT_PREFIX_W, i == 1 and INPUT_PREFIX or pad, "dim", pad)
  end
  for row = first, #lines do
    row_actions[row] = { feedback = true }
  end
  return text and #lines or 1
end

local function render_confirming(state, width)
  local lines = {}
  local row_actions = {}
  local tabs, ranges = render_tab_bar(state, width)
  lines[#lines + 1] = tabs
  row_actions[1] = { tabs = ranges }
  lines[#lines + 1] = {}
  lines[#lines + 1] = { { " Review your answers:", "bold" } }
  lines[#lines + 1] = {}

  local arrow_pad = string.rep(" ", ARROW_PREFIX_W)

  for i = 1, #state.questions do
    local ans = state.answers[i]
    local ans_text = (ans and #ans > 0) and table.concat(ans, ", ") or "(no answer)"
    local q_prefix = " " .. i .. ". "
    local q_prefix_w = display_width(q_prefix)
    local q_pad = string.rep(" ", q_prefix_w)

    for j, md_line in ipairs(question_md(state, i, width - q_prefix_w)) do
      append_wrapped(lines, md_line, width - q_prefix_w, j == 1 and q_prefix or q_pad, "", q_pad)
    end
    append_wrapped(lines, { { ans_text, "success" } }, width - ARROW_PREFIX_W, ARROW_PREFIX, "dim", arrow_pad)
    lines[#lines + 1] = separator_row(width)
  end

  local focus_row = append_feedback(state, lines, row_actions, width - 1)

  lines[#lines + 1] = {}
  local footer
  if state.mode == MODE.EDITING_FEEDBACK then
    footer = { { "Shift+Enter", "newline" }, { "Shift+Tab", "back" }, { "Enter/Esc", "done" } }
  else
    -- A narrow form cuts the hints off from the left, so the optional key goes first.
    footer = { { "Tab", "feedback" }, { "Enter", "submit" }, { "Shift+Tab", "back" }, { "Esc", "dismiss" } }
  end
  return {
    lines = lines,
    focus_row = focus_row,
    reserved_top = 2,
    footer = footer,
    row_actions = row_actions,
  }
end

local function render(state, width)
  if on_review(state) then
    return render_confirming(state, width)
  end
  return render_selecting(state, width)
end

local function handle_click(state, result, ev)
  local action = result.row_actions[ev.row]
  if not action or not ev.col or ev.col < 1 then
    return state
  end
  if action.tabs then
    for _, range in ipairs(action.tabs) do
      if ev.col >= range.first and ev.col <= range.last then
        state.tab = range.tab or state.tab
        state.mode = range.review and MODE.CONFIRMING or MODE.SELECTING
        state.cursor = 1
        break
      end
    end
  elseif action.input then
    focused_input(state):click(action.input, action.input_row, ev.col)
  elseif action.feedback then
    state.mode = MODE.EDITING_FEEDBACK
  elseif action.cursor then
    state.cursor = action.cursor
    state.mode = MODE.SELECTING
    return handle_selecting(state, "enter")
  end
  return state
end

QuestionForm._handle_click = handle_click
QuestionForm._initial_state = initial_state
QuestionForm._handle_key = handle_key
QuestionForm._render = render
QuestionForm._is_selected = is_selected
QuestionForm._wrap_spans = wrap_spans
QuestionForm.MODE = MODE

function QuestionForm.open(questions)
  local state = initial_state(questions)
  local buf = makima.ui.buf()
  local max_h = math.floor(makima.ui.terminal_size().rows * MAX_HEIGHT_RATIO)

  local win = makima.ui.open_win(buf, {
    title = " Question ",
    height = max_h,
    width = "100%",
    border = "rounded",
    reserved_bottom = 1,
    focus = true,
    needs_input = true,
    split = "below",
  })

  local width = win.width
  while true do
    local result = render(state, width)
    win:set_config({
      height = math.min(#result.lines + CHROME, max_h),
      reserved_top = result.reserved_top,
      footer = result.footer,
    })
    buf:set_lines(result.lines)
    win:set_cursor(result.focus_row)

    local ev = win:recv()
    if not ev or ev.type == "close" then
      return { type = "dismiss" }
    end

    if ev.type == "resize" then
      width = ev.width
      max_h = math.floor(makima.ui.terminal_size().rows * MAX_HEIGHT_RATIO)
    elseif ev.type == "paste" then
      state = handle_paste(state, ev.text)
    elseif ev.type == "click" then
      state = handle_click(state, result, ev)
      if state.done then
        win:close()
        return state.done
      end
    elseif ev.type == "key" then
      state = handle_key(state, ev.key)
      if state.done then
        win:close()
        return state.done
      end
    end
  end
end

return QuestionForm
