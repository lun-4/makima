local QuestionHelpers = require("question_helpers")
local ToolView = require("makima.tool_view")

-- What the user entered in the last form of an agent that was dismissed, so
-- that the same questions begin with it when they are asked again.
local dismissed = makima.state.register("dismissed", { scope = "agent", version = 1 })

local DESCRIPTION = [[Use this tool when you need to ask the user questions during execution. This allows you to:
- Gather user preferences or requirements
- Clarify ambiguous instructions
- Get decisions on implementation choices as you work
- Offer choices to the user about what direction to take

Rules:
- `custom` enabled by default adds "Type your own answer" - don't include catch-all options.
- Answers returned as arrays of labels. Set `multiSelect: true` for multi-select.
- Put recommended option first with "(Recommended)" suffix.]]

local function normalize(questions)
  questions = questions or {}
  for _, q in ipairs(questions) do
    q.options = q.options or {}
    q.header = q.header or ""
    q.multiple = q.multiSelect or false
  end
  return questions
end

-- The questions as the form shows them: a draft is for these and no others.
local function key_of(questions)
  local parts = {}
  for i, q in ipairs(questions) do
    local options = {}
    for j, option in ipairs(q.options) do
      options[j] = { option.label, option.description or "" }
    end
    parts[i] = { q.question or "", q.header, q.multiple, options }
  end
  return assert(makima.json.encode(parts))
end

-- The questions for the form, each with what was entered when the same ones
-- were dismissed last, and whether there was such a draft. A session without
-- state has none.
local function with_draft(questions, key, ctx)
  local last = dismissed:get(ctx)
  if type(last) ~= "table" or last.key ~= key then
    return questions, false
  end
  local asked = {}
  for i, q in ipairs(questions) do
    local copy = { draft = last.answers and last.answers[i], draft_feedback = i == 1 and last.feedback or nil }
    for field, value in pairs(q) do
      copy[field] = value
    end
    asked[i] = copy
  end
  return asked, true
end

-- The answer counts without a draft, so a draft that cannot be kept is only logged.
local function keep_draft(ctx, draft)
  local _, err
  if draft then
    _, err = dismissed:set(ctx, draft)
  else
    _, err = dismissed:delete(ctx)
  end
  if err then
    makima.log.warn("question: the draft was not kept: " .. tostring(err))
  end
end

local function answered(questions, answers, feedback, opts)
  return {
    llm_output = QuestionHelpers.format_answers(questions, answers, feedback),
    state = { answers = answers, feedback = feedback },
    body = QuestionHelpers.render_card(questions, answers, opts, feedback),
  }
end

makima.api.register_tool({
  name = "question",
  resumable = true,
  description = DESCRIPTION,
  schema = {
    type = "object",
    required = { "questions" },
    properties = {
      questions = {
        type = "array",
        description = "List of questions to ask the user",
        items = {
          type = "object",
          required = { "question" },
          properties = {
            question = { type = "string", description = "The question text" },
            header = { type = "string", description = "Short tab header for the question" },
            options = {
              type = "array",
              description = "List of predefined options",
              items = {
                type = "object",
                required = { "label" },
                properties = {
                  label = { type = "string", description = "Option label" },
                  description = { type = "string", description = "Option description" },
                },
              },
            },
            multiSelect = {
              type = "boolean",
              description = "Whether multiple options can be selected",
              alias = "multiple",
            },
          },
        },
      },
    },
  },
  audiences = { "main" },
  timeout = false,
  header = function(input)
    local n = #input.questions
    return n .. " question" .. (n == 1 and "" or "s")
  end,
  handler = function(input, ctx)
    local questions = normalize(input.questions)
    if #questions == 0 then
      return { llm_output = "error: at least one question is required", is_error = true }
    end
    local opts = QuestionHelpers.view_opts(ctx)
    local mode, mode_err = ctx:question_mode()
    if mode_err then
      return { llm_output = "error: " .. mode_err, is_error = true }
    end
    if mode == "headless" then
      return {
        llm_output = "error: the question tool needs an interactive UI or an ACP host with elicitation support; ask the user in plain text instead",
        is_error = true,
      }
    end
    local key = key_of(questions)
    local asked, had_draft = with_draft(questions, key, ctx)
    local payload, ask_err = ctx:ask(asked)
    if ask_err then
      return { llm_output = "error: " .. ask_err, is_error = true }
    end
    if payload.dismissed then
      -- What was entered stays on the card and in the journal, but the model
      -- gets no answers the user did not send. A client that sends no answers
      -- may not have shown the draft, so it stays.
      local entered = payload.feedback ~= nil
      for _, answer in ipairs(payload.answers or {}) do
        entered = entered or #answer > 0
      end
      if entered then
        keep_draft(ctx, { key = key, answers = payload.answers, feedback = payload.feedback })
      elseif payload.answers and had_draft then
        keep_draft(ctx, nil)
      end
      return {
        llm_output = "(question dismissed by user)",
        state = { dismissed = true, answers = payload.answers, feedback = payload.feedback },
        body = QuestionHelpers.render_card(questions, payload.answers, opts, payload.feedback, true),
      }
    end
    if had_draft then
      keep_draft(ctx, nil)
    end
    return answered(questions, payload.answers or {}, payload.feedback, opts)
  end,
  -- No state means a session older than the card: its output is the markdown
  -- list the tool used to return.
  restore = function(input, output, is_error, ctx)
    local opts = QuestionHelpers.view_opts(ctx)
    local state = ctx:state()
    if not state then
      return ToolView.restore_markdown(output, is_error, opts)
    end
    return QuestionHelpers.render_card(normalize(input.questions), state.answers, opts, state.feedback, state.dismissed)
  end,
})
