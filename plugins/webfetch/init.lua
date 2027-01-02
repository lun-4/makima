local ToolView = require("makima.tool_view")
local output_limits = require("makima.output_limits")
local trim = require("makima.lines").trim

local VALID_FORMATS = { markdown = true, text = true, html = true }
local DEFAULT_FORMAT = "markdown"
local SKIP_TAGS = { script = true, style = true, noscript = true }
local ACCEPT_HEADERS = {
  html = "text/html,*/*;q=0.5",
  text = "text/plain,text/html;q=0.9,*/*;q=0.5",
  markdown = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.5",
}

-- What a server sends as Markdown. JSON and plain text stay as they are, in
-- whatever format they were asked for.
local MARKDOWN_TYPES = { "text/markdown", "text/x-markdown" }

local LT, GT, SLASH, SPACE, TAB, CR, LF = 60, 62, 47, 32, 9, 13, 10
local function is_ws(b)
  return b == SPACE or b == TAB or b == CR or b == LF
end

local function strip_html(html)
  local out = {}
  local in_tag = false
  local tag_start = 0
  local skip_tag = nil
  local last_was_space = true

  for i = 1, #html do
    local b = html:byte(i)
    if b == LT then
      in_tag = true
      tag_start = i + 1
    elseif b == GT then
      in_tag = false
      local tag_str = html:sub(tag_start, i - 1):lower()
      local tag_name = tag_str:match("^%s*(%S+)")

      if skip_tag then
        if tag_name and tag_name:byte(1) == SLASH and tag_name:sub(2) == skip_tag then
          skip_tag = nil
        end
      elseif tag_name and SKIP_TAGS[tag_name] then
        skip_tag = tag_name
      end

      if not skip_tag and #out > 0 and not last_was_space then
        out[#out + 1] = " "
        last_was_space = true
      end
    elseif in_tag then
      -- accumulate nothing; we use sub(tag_start, i-1) on close
    elseif not skip_tag then
      if is_ws(b) then
        if not last_was_space and #out > 0 then
          out[#out + 1] = " "
          last_was_space = true
        end
      else
        out[#out + 1] = html:sub(i, i)
        last_was_space = false
      end
    end
  end

  local result = table.concat(out)
  return trim(result)
end

-- Whether a body fetched as {fmt}, with the lowercase content type {ct}, is
-- Markdown. HTML is once it {converted}.
local function is_markdown(fmt, ct, converted)
  if fmt ~= "markdown" then
    return false
  end
  if converted then
    return true
  end
  for _, markdown in ipairs(MARKDOWN_TYPES) do
    if ct:find(markdown, 1, true) then
      return true
    end
  end
  return false
end

local function body_view(text, markdown, ctx)
  local view_opts = ToolView.tool_opts(ctx, "web")
  if not markdown then
    return ToolView.restore(text, view_opts)
  end
  local buf = makima.ui.buf()
  local view = ToolView.new(buf, view_opts)
  if not view:set_markdown(text) then
    view:append_text(text)
  end
  view:finish()
  return buf
end

local opts = makima.api.register_options(output_limits.extend({
  max_response_bytes = {
    default = 5 * 1024 * 1024,
    min = 1024,
    desc = "Stop reading a response after this many bytes.",
  },
}))

makima.api.register_tool({
  name = "webfetch",
  kind = "fetch",
  permission = "net",
  description = [[Fetch a URL and return its contents.

- Supports markdown (default), text, or html output formats.
- HTTP URLs are auto-upgraded to HTTPS.
- Max response size is 5MB, max timeout is 120s.
- Best used inside code_execution with some truncation / filter to avoid context bloat.]],

  schema = {
    type = "object",
    properties = {
      url = { type = "string", description = "URL to fetch (http:// or https://)", required = true },
      format = { type = "string", description = "Output format: markdown (default), text, or html" },
      timeout = { type = "integer", description = "Timeout in seconds (default 30, max 120)" },
    },
  },
  permission_scopes = "url",

  header = function(input)
    local fmt = input.format
    if fmt and fmt ~= DEFAULT_FORMAT then
      return input.url .. " [" .. fmt .. "]"
    end
    return input.url
  end,

  restore = function(_input, output, is_error, ctx)
    local state = ctx:state()
    return body_view(output, not is_error and type(state) == "table" and state.markdown == true, ctx)
  end,

  handler = function(input, ctx)
    local url = input.url
    if not url then
      return { llm_output = "error: url is required", is_error = true }
    end

    local fmt = input.format or DEFAULT_FORMAT
    if not VALID_FORMATS[fmt] then
      return { llm_output = "error: unknown format: " .. tostring(fmt), is_error = true }
    end

    local max_lines, max_bytes = output_limits.resolve(opts, ctx)

    local resp, err = makima.net.request(url, {
      timeout = input.timeout or 30,
      max_bytes = opts.max_response_bytes,
      headers = {
        ["Accept"] = ACCEPT_HEADERS[fmt],
      },
    })
    if not resp then
      return { llm_output = "error: " .. tostring(err), is_error = true }
    end

    if resp.status < 200 or resp.status >= 300 then
      return { llm_output = "error: HTTP " .. tostring(resp.status), is_error = true }
    end

    local content_type = resp.content_type or ""
    local ct = content_type:lower()
    if ct:find("^image/") and not ct:find("svg") then
      return { llm_output = "error: image content cannot be displayed as text", is_error = true }
    end
    -- Text never has NUL, PDFs and zips almost always do. The model can act on this error,
    -- not on a page of U+FFFD.
    if resp.body:find("\0", 1, true) then
      return {
        llm_output = "error: binary content (" .. content_type .. ") cannot be displayed as text",
        is_error = true,
      }
    end

    -- Decode before truncating, so the cut counts final bytes and not legacy ones that triple.
    local body = makima.text.to_utf8(resp.body)
    local is_html = ct:find("text/html") ~= nil

    local converted = false
    if fmt == "markdown" and is_html then
      local markdown = makima.text.html_to_markdown(body)
      converted = markdown ~= nil
      body = markdown or body
    elseif fmt == "text" and is_html then
      body = strip_html(body)
    end

    local markdown = is_markdown(fmt, ct, converted)
    return {
      llm_output = body,
      output_limits = { max_lines = max_lines, max_bytes = max_bytes },
      body = body_view(body, markdown, ctx),
      -- What restore cannot tell from the output.
      state = markdown and { markdown = true } or nil,
    }
  end,
})
