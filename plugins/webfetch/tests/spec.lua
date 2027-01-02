local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local URL = "https://example.com/page"
local HTML = "text/html; charset=utf-8"
local CONNECT_ERR = "could not connect"
local TEXT_ACCEPT = "text/plain,text/html;q=0.9,*/*;q=0.5"
local TOOL_CTX = {
  output_mode = function()
    return "compact"
  end,
  config = function(_, _, default)
    return default
  end,
  tool_output_lines = function()
    return {}
  end,
}

local webfetch
local register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  webfetch = spec
end
load_plugin()
makima.api.register_tool = register_tool

-- Runs the real handler with `makima.net.request` answering {resp, err};
-- returns its result and the request it sent.
local function fetch(input, resp, err)
  local request = makima.net.request
  local sent
  makima.net.request = function(url, opts)
    sent = { url = url, opts = opts }
    return resp, err
  end
  local ok, result = pcall(webfetch.handler, input, TOOL_CTX)
  makima.net.request = request
  assert(ok, result)
  return result, sent
end

local function html_page(body)
  return { status = 200, content_type = HTML, body = body }
end

local STRIP_CASES = {
  { name = "nested_tags_and_whitespace", html = "<div><p>Hello <b>world</b></p></div>", want = "Hello world" },
  { name = "collapses_spaces", html = "   <p>  lots   of    spaces  </p>   ", want = "lots of spaces" },
  { name = "collapses_newlines", html = "<p>line1\n\n\nline2</p>", want = "line1 line2" },
  { name = "drops_script", html = "before<script>alert('xss')</script>after", want = "before after" },
  { name = "drops_style", html = "before<style>.a{color:red}</style>after", want = "before after" },
  { name = "drops_noscript", html = "before<noscript>enable js</noscript>after", want = "before after" },
  { name = "drops_uppercase_script", html = "a<SCRIPT>evil()</SCRIPT>b", want = "a b" },
  { name = "ignores_tags_inside_script", html = "a<script>var x = '<div>not real</div>';</script>b", want = "a b" },
  {
    name = "keeps_text_around_script",
    html = "<p>keep</p><script>drop</script><p>also keep</p>",
    want = "keep also keep",
  },
  { name = "separates_cells", html = "<td>cell1</td><td>cell2</td>", want = "cell1 cell2" },
  { name = "drops_attributes", html = '<a href="http://example.com" class="link">click</a>', want = "click" },
  { name = "self_closing_tag_separates", html = "before<br/>after", want = "before after" },
  { name = "empty_tags", html = "<div><span></span></div>", want = "" },
  { name = "unclosed_tag", html = "hello<div", want = "hello" },
}

for _, c in ipairs(STRIP_CASES) do
  case("text_format_strips_html_" .. c.name, function()
    local result = fetch({ url = URL, format = "text" }, html_page(c.html))
    eq(result.is_error, nil)
    eq(result.llm_output, c.want)
  end)
end

case("text_format_asks_for_text_at_the_url", function()
  local _, sent = fetch({ url = URL, format = "text" }, html_page(""))
  eq(sent.url, URL)
  eq(sent.opts.headers.Accept, TEXT_ACCEPT)
end)

case("html_format_returns_the_page_as_is", function()
  local page = "<p>Hello</p>"
  eq(fetch({ url = URL, format = "html" }, html_page(page)).llm_output, page)
end)

local ERROR_CASES = {
  { name = "missing_url", input = {}, want = "error: url is required" },
  { name = "unknown_format", input = { url = URL, format = "pdf" }, want = "error: unknown format: pdf" },
  { name = "error_status", input = { url = URL }, resp = { status = 404, body = "" }, want = "error: HTTP 404" },
  { name = "failed_request", input = { url = URL }, err = CONNECT_ERR, want = "error: " .. CONNECT_ERR },
  {
    name = "image",
    input = { url = URL },
    resp = { status = 200, content_type = "image/png", body = "" },
    want = "error: image content cannot be displayed as text",
  },
  {
    name = "binary",
    input = { url = URL },
    resp = { status = 200, content_type = "application/pdf", body = "%PDF\0" },
    want = "error: binary content (application/pdf) cannot be displayed as text",
  },
}

for _, c in ipairs(ERROR_CASES) do
  case("handler_rejects_" .. c.name, function()
    local result = fetch(c.input, c.resp, c.err)
    eq(result.is_error, true)
    eq(result.llm_output, c.want)
  end)
end

local MARKDOWN_BODY = "# Title\n\nSome **text**"
local CONVERTED = "converted"

-- Runs {fn} with Markdown counted, tasks run at once, and HTML converted to
-- {converted}. Returns what {fn} returns and how often Markdown was drawn.
local function drawing_markdown(converted, fn)
  local original = {
    buf = makima.ui.buf,
    markdown = makima.ui.markdown,
    run = makima.async.run,
    html_to_markdown = makima.text.html_to_markdown,
  }
  local calls = 0
  makima.ui.buf = function()
    return { set_lines = function() end, on = function() end }
  end
  makima.ui.markdown = function()
    calls = calls + 1
    return {}
  end
  makima.async.run = function(task)
    task()
  end
  makima.text.html_to_markdown = function()
    return converted
  end
  local ok, result = pcall(fn)
  makima.ui.buf, makima.ui.markdown, makima.async.run = original.buf, original.markdown, original.run
  makima.text.html_to_markdown = original.html_to_markdown
  assert(ok, tostring(result))
  return result, calls
end

local MARKDOWN_VIEW_CASES = {
  { name = "markdown", content_type = "text/markdown; charset=utf-8", want = 1 },
  { name = "x_markdown", content_type = "text/X-Markdown", format = "markdown", want = 1 },
  { name = "json", content_type = "application/json", want = 0 },
  { name = "plain_text", content_type = "text/plain", want = 0 },
  { name = "markdown_as_text", content_type = "text/markdown", format = "text", want = 0 },
  { name = "html", content_type = HTML, want = 1, output = CONVERTED },
  { name = "upper_case_html", content_type = "Text/HTML", want = 1, output = CONVERTED },
  { name = "html_that_did_not_convert", content_type = HTML, converted = false, want = 0 },
  { name = "html_as_html", content_type = HTML, format = "html", want = 0 },
}

for _, c in ipairs(MARKDOWN_VIEW_CASES) do
  case("markdown_view_for_" .. c.name, function()
    local converted = c.converted ~= false and CONVERTED or nil
    local result, calls = drawing_markdown(converted, function()
      local page = { status = 200, content_type = c.content_type, body = MARKDOWN_BODY }
      return fetch({ url = URL, format = c.format }, page)
    end)
    eq(calls, c.want)
    eq(result.llm_output, c.output or MARKDOWN_BODY)
    eq(result.state ~= nil, c.want > 0, "restore hears whether it was Markdown")
  end)
end

-- A view of one table per line of this would exhaust the plugin VM's memory.
local NEWLINE_HEAVY_BYTES = 5 * 1024 * 1024

case("markdown_view_of_a_newline_heavy_response", function()
  local result, calls = drawing_markdown(nil, function()
    local page = { status = 200, content_type = "text/markdown", body = string.rep("\n", NEWLINE_HEAVY_BYTES) }
    return fetch({ url = URL }, page)
  end)
  eq(calls, 1)
  eq(#result.llm_output, NEWLINE_HEAVY_BYTES)
end)

for _, c in ipairs({
  { name = "markdown", state = { markdown = true }, want = 1 },
  { name = "plain", state = nil, want = 0 },
  { name = "error", state = { markdown = true }, is_error = true, want = 0 },
}) do
  case("restore_draws_" .. c.name, function()
    local ctx = {
      state = function()
        return c.state
      end,
      tool_output_lines = function()
        return {}
      end,
    }
    local _, calls = drawing_markdown(nil, function()
      return webfetch.restore({ url = URL }, MARKDOWN_BODY, c.is_error or false, ctx)
    end)
    eq(calls, c.want)
  end)
end

th.report()
