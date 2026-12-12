-- Labels each transcript message with the model that wrote it. The assistant
-- label is the model id without its provider, and the thinking label adds
-- `[thinking]`, so thinking blocks read `gpt-6.1-sol[thinking]>`. The id stays
-- as it is: ids follow no common format, and a date suffix is useful.
-- It loads after init.lua, so a user policy overrides it from a
-- `PluginsLoaded` autocmd, or disables it with plugins.model_labels.enabled.

local THINKING_SUFFIX = "[thinking]"

makima.ui.set_assistant_label(function(_, m)
  return m.model.id
end)

makima.ui.set_thinking_label(function(_, m)
  return m.model.id .. THINKING_SUFFIX
end)
