-- Keeps secrets out of what the model reads. A tool's output gets a placeholder
-- for each one, and `bash` and the tools that write files put the secret back
-- when they use it.
--
-- `bash` does so as the last thing before the command starts. An input layer
-- would be too early: the permission prompt, the row in the chat and the
-- classifier of `/automode`, which is a model too, would all get the secret.

local redactor = require("redactor")

local KEY_BYTES = 32
local FILE_TOOLS = { "write", "edit", "multiedit", "edit_lines", "insert_lines" }
-- Fields that say what a value is, or where, and that others rely on.
local KEPT_FIELDS = { type = true, path = true }

local options = makima.api.register_options({
  extra_names = {
    default = "",
    desc = "Names of environment variables whose values are secrets too, separated by commas.",
  },
})

local extra_names = {}
for name in options.extra_names:gmatch("[^%s,]+") do
  extra_names[name] = true
end

local secrets = redactor.new(assert(makima.crypto.random_bytes(KEY_BYTES)))
secrets:learn_environment(makima.uv.os_environ(), extra_names)

-- Calls {fn} for each text inside {value} and keeps what it returns, until it
-- returns nil and a reason.
local function each_text(value, fn)
  for field, inner in pairs(value) do
    if type(inner) == "table" then
      local ok, reason = each_text(inner, fn)
      if not ok then
        return nil, reason
      end
    elseif type(inner) == "string" and not KEPT_FIELDS[field] then
      local text, reason = fn(inner)
      if not text then
        return nil, reason
      end
      value[field] = text
    end
  end
  return true
end

local function hide_output(prev, output, ctx)
  local holds_key = false
  each_text(output, function(text)
    secrets:learn_from(text)
    holds_key = holds_key or redactor.holds_private_key(text)
    return text
  end)
  -- The chat builds a view again from its state, and `read` keeps one string
  -- for each line there, so only the first line of a key would be hidden.
  if holds_key then
    output.state = nil
  end
  each_text(output, function(text)
    return secrets:hide(text)
  end)
  return prev(output, ctx)
end

local hidden_tools = {}

local function hide_output_of(tool)
  if not hidden_tools[tool] then
    hidden_tools[tool] = true
    makima.api.set_slot("tool." .. tool .. ".output", hide_output)
  end
end

for _, tool in ipairs(makima.api.get_tools()) do
  hide_output_of(tool.name)
end

-- The tools of an MCP server are in no list. A layer that comes while a call
-- runs still gets its output.
makima.api.create_autocmd("ToolStart", {
  callback = function(ev)
    hide_output_of(ev.data.tool)
  end,
})

for _, tool in ipairs(FILE_TOOLS) do
  makima.api.set_slot("tool." .. tool .. ".input", function(prev, input, ctx)
    local ok, reason = each_text(input, function(text)
      return secrets:reveal(text)
    end)
    if not ok then
      return nil, reason
    end
    return prev(input, ctx)
  end)
end

makima.api.set_slot("bash.command", function(prev, command)
  local revealed, reason = secrets:reveal(command, true)
  if not revealed then
    return nil, reason
  end
  return prev(revealed)
end)

makima.api.register_prompt_hint({
  slot = "tool_usage",
  name = "redact",
  content = "- A word like `__secret_API_KEY_0123456789ab__` in a tool result stands for a secret that is hidden from you. Copy it as it is into **bash** commands and file edits: the real value takes its place there. Do not try to find out the value.",
})
