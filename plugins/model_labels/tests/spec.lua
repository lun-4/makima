local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

-- Loads the plugin and returns the assistant and thinking policies it set.
local function policies()
  local originals = {
    assistant = makima.ui.set_assistant_label,
    thinking = makima.ui.set_thinking_label,
  }
  local assistant, thinking
  makima.ui.set_assistant_label = function(fn)
    assistant = fn
  end
  makima.ui.set_thinking_label = function(fn)
    thinking = fn
  end
  load_plugin()
  makima.ui.set_assistant_label = originals.assistant
  makima.ui.set_thinking_label = originals.thinking
  return assistant, thinking
end

local function context(provider, id)
  return {
    agent = { id = "agent" },
    model = { provider = provider, id = id, thinking = "off", fast = false },
    mode = "build",
    generation = 1,
  }
end

for _, model in ipairs({
  { provider = "openai", id = "gpt-6.1-sol" },
  { provider = "anthropic", id = "claude-opus-5-5-20261101" },
  { provider = "fireworks", id = "accounts/fireworks/models/kimi-k3" },
}) do
  case("labels_with_the_bare_model_id_" .. model.provider, function()
    local assistant, thinking = policies()
    local m = context(model.provider, model.id)
    eq(assistant(nil, m), model.id)
    eq(thinking(nil, m), model.id .. "[thinking]")
  end)
end
