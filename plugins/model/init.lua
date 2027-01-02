-- `@model:` completion source and expander. Pairs `@model:spec` candidates
-- with the available models (`{provider, id}` tables) the UI passes through
-- `ctx.models`, and
-- rewrites `@model:spec` (and the `@m:` alias) into a `<model:spec>` intent token
-- at submit. Standalone `@model:` with no subagent has no effect: use `/model`
-- to switch the session model.

local ReferenceChip = require("makima.reference_chip")

makima.api.register_completion_source("model", {
  get_items = function(ctx)
    local models = ctx.models or {}
    local items = {}
    for _, model in ipairs(models) do
      local spec = makima.model.format(model)
      items[#items + 1] = {
        label = "model:" .. spec,
        kind = "model",
        insertion = "@model:" .. spec .. " ",
      }
    end
    return items
  end,
})

local function expand_model(ref)
  return "<model:" .. ref.value .. ">", nil
end

makima.api.register_expander("model", expand_model)
makima.api.register_expander("m", expand_model)
makima.api.register_reference_renderer("model", ReferenceChip.renderer("model"))

-- `after_instructions` is a system-only slot, so this teaches the main agent
-- what the token means without costing subagent prompts any tokens.
makima.api.register_prompt_hint({
  slot = "after_instructions",
  content = "A `<model:spec>` token in a user message (typed as `@model:spec`) requests that model for an accompanying subagent reference: pass the spec to the delegation tool's `model` input when its schema offers one. A `<model:spec>` with no subagent has no effect; the /model command switches the session model.",
})
