-- /history and Ctrl+R list the prompts sent earlier, newest first. Alt+P and
-- Alt+N go one whole prompt back or forward without the list.

local ListPicker = require("makima.list_picker")

local COMMAND = "/history"
local EMPTY_MSG = "No prompts yet"
local LOADING_MSG = "Loading prompts…"
-- The store can be on another machine, and Ctrl+R looks dead until it answers.
local LOADING_AFTER_MS = 500
local FOOTER = {
  { "Enter", "use" },
  { "Ctrl+R", "older" },
  { "Ctrl+D", "delete" },
  { "Esc", "cancel" },
}

local function to_item(prompt)
  local first_line = prompt.text:match("^[^\n]*"):gsub("%c", " ")
  local _, more = prompt.text:gsub("\n", "")
  return {
    id = prompt.id,
    label = first_line,
    detail = more > 0 and "+" .. more .. (more == 1 and " line" or " lines") or nil,
    age = prompt.time or false,
    filter_text = prompt.text,
  }
end

local function browse(ctx)
  local slow = makima.defer_fn(function()
    makima.notify(LOADING_MSG)
  end, LOADING_AFTER_MS)
  local prompts, err = makima.input_history.list()
  if slow then
    slow:stop()
  end
  if not prompts then
    makima.notify(err)
    return
  end
  local items = {}
  for _, prompt in ipairs(prompts) do
    -- A typed command goes into the history, and so does this one.
    if prompt.text ~= COMMAND then
      items[#items + 1] = to_item(prompt)
    end
  end
  if #items == 0 then
    makima.notify(EMPTY_MSG)
    return
  end
  local picked = ListPicker.open(items, {
    title = " Prompt history ",
    footer = FOOTER,
    next_keys = { "ctrl+r" },
    on_delete = function(index)
      local _, remove_err = makima.input_history.remove(items[index].id)
      if remove_err then
        makima.notify(remove_err)
      end
      return not remove_err
    end,
  })
  if picked.type == "choice" then
    local _, recall_err = makima.input_history.recall(ctx, items[picked.index].id)
    if recall_err then
      makima.notify(recall_err)
    end
  end
end

-- By session id. A press can arrive before the window of an earlier one is up,
-- for example over a slow connection. It must not open a second list, but a list
-- that waits in another tab must not block this one.
local browsing = {}

local function open(_, ctx)
  local session = ctx and ctx:session_id() or ""
  if browsing[session] then
    return
  end
  browsing[session] = true
  local ok, err = pcall(browse, ctx)
  browsing[session] = nil
  if not ok then
    error(err, 0)
  end
end

makima.api.register_command({
  name = "/history",
  description = "Browse and reuse earlier prompts",
  tui_only = true,
  handler = open,
})

makima.keymap.set("n", "<C-r>", open, { desc = "Browse prompt history", name = "prompt_history" })

makima.keymap.set("n", "<M-p>", function()
  makima.ui.action("history_prev")
end, { desc = "Previous prompt", name = "previous_prompt" })

makima.keymap.set("n", "<M-n>", function()
  makima.ui.action("history_next")
end, { desc = "Next prompt", name = "next_prompt" })
