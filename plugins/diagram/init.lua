-- /diagram: draws the Mermaid diagrams of the latest reply that has some. The chat
-- shows their source, which is hard to read once a chart has more than a few arrows.

local diagram_window = require("diagram_window")
local mermaid = require("mermaid")

local NO_AGENT = "this chat has no agent"
local NO_DIAGRAM = "No reply in this chat has a Mermaid diagram."

local function latest_sources(messages)
  for index = #messages, 1, -1 do
    local message, sources = messages[index], {}
    if message.role == "assistant" then
      for _, block in ipairs(message.content) do
        if block.type == "text" then
          for _, source in ipairs(mermaid.find(block.text)) do
            sources[#sources + 1] = source
          end
        end
      end
    end
    if #sources > 0 then
      return sources
    end
  end
end

makima.api.register_command({
  name = "/diagram",
  description = "Draw the Mermaid diagrams of the latest reply that has some",
  tui_only = true,
  handler = function(_, ctx)
    local agent, err
    if ctx then
      agent, err = ctx:agent()
    end
    local messages
    if agent then
      messages, err = agent:history(ctx, { image_data = false })
    end
    if not messages then
      makima.notify("Diagram: " .. tostring(err or NO_AGENT))
      return
    end
    local sources = latest_sources(messages)
    if sources then
      diagram_window.show(sources)
    else
      makima.notify(NO_DIAGRAM)
    end
  end,
})
