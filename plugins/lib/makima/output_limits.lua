-- Shared per-tool output limit options, so the tools that support them
-- cannot drift apart.

local DEFAULT_MAX_OUTPUT_LINES = 2000
local DEFAULT_MAX_OUTPUT_BYTES = 50 * 1024
local DEFAULT_MAX_LINE_BYTES = 1000

local M = {}

M.DEFAULT_MAX_LINE_BYTES = DEFAULT_MAX_LINE_BYTES
M.specs = {
  max_output_lines = { type = "integer", desc = "Override `agent.max_output_lines` for this tool's model output." },
  max_output_bytes = { type = "integer", desc = "Override `agent.max_output_bytes` for this tool's model output." },
}

--- Per-line cap, or nil for full output.
function M.line_bytes(ctx)
  if ctx:output_mode() ~= "full" then
    return ctx:config("max_line_bytes", DEFAULT_MAX_LINE_BYTES)
  end
end

function M.extend(spec)
  for name, s in pairs(M.specs) do
    spec[name] = s
  end
  return spec
end

--- Returns max_lines, max_bytes: tool override when set, agent-wide otherwise.
--- Full output returns nil, nil.
function M.resolve(opts, ctx)
  if ctx:output_mode() == "full" then
    return nil, nil
  end
  return opts.max_output_lines or ctx:config("max_output_lines", DEFAULT_MAX_OUTPUT_LINES),
    opts.max_output_bytes or ctx:config("max_output_bytes", DEFAULT_MAX_OUTPUT_BYTES)
end

return M
