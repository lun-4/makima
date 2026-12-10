local parse_sse_response = require("parse_sse")
local NO_RESULTS_MSG = "No search results found"
local RATE_LIMIT_MSG = "rate limit exceeded"
local QUERY = "rust async runtime"

local failures = {}

local function case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    table.insert(failures, name .. ": " .. tostring(err))
  end
end

local function eq(actual, expected, msg)
  if actual ~= expected then
    error((msg or "") .. "\nexpected: " .. tostring(expected) .. "\n  actual: " .. tostring(actual))
  end
end

local function make_sse(text)
  return "data: "
    .. makima.json.encode({
      jsonrpc = "2.0",
      result = {
        content = { { type = "text", text = text } },
      },
    })
end

local function sse_line(obj)
  return "data: " .. makima.json.encode(obj)
end

-- ── parse_sse_response ──

local SSE_PARSE_ERROR = "SSE JSON parse error"
local NO_RESULT_LINE = sse_line({ id = 1, method = "something" })

local PARSE_SSE_CASES = {
  {
    name = "extracts_text",
    body = "event: message\n" .. make_sse("Rust is a systems language") .. "\n",
    text = "Rust is a systems language",
  },
  { name = "first_data_line_wins", body = make_sse("first") .. "\n" .. make_sse("second") .. "\n", text = "first" },
  { name = "empty_body", body = "", text = NO_RESULTS_MSG },
  { name = "empty_content_array", body = sse_line({ result = { content = {} } }), text = NO_RESULTS_MSG },
  { name = "missing_content_key", body = sse_line({ result = {} }), text = NO_RESULTS_MSG },
  {
    name = "empty_text_falls_through",
    body = make_sse("") .. "\n" .. make_sse("actual result"),
    text = "actual result",
  },
  {
    name = "non_string_text_falls_through",
    body = sse_line({ result = { content = { { type = "text", text = 42 } } } }),
    text = NO_RESULTS_MSG,
  },
  {
    name = "skips_non_data_lines",
    body = "event: message\nid: 1\nretry: 1000\n" .. make_sse("found it") .. "\n",
    text = "found it",
  },
  {
    name = "data_with_no_result_key_falls_through",
    body = NO_RESULT_LINE .. "\n" .. make_sse("actual"),
    text = "actual",
  },
  { name = "only_no_result_lines_returns_no_results", body = NO_RESULT_LINE, text = NO_RESULTS_MSG },
  { name = "malformed_json_is_error", body = "data: {not valid json}", err = SSE_PARSE_ERROR },
  {
    name = "jsonrpc_error_is_error",
    body = sse_line({ id = 1, error = { code = -32000, message = RATE_LIMIT_MSG } }),
    err = RATE_LIMIT_MSG,
  },
  {
    name = "tool_is_error_is_error",
    body = sse_line({ result = { isError = true, content = { { type = "text", text = RATE_LIMIT_MSG } } } }),
    err = RATE_LIMIT_MSG,
  },
}

for _, c in ipairs(PARSE_SSE_CASES) do
  case("parse_sse_" .. c.name, function()
    local text, err = parse_sse_response(c.body)
    eq(text, c.text)
    if c.err then
      assert(err and err:find(c.err, 1, true), "expected error containing " .. c.err .. ", got: " .. tostring(err))
    else
      eq(err, nil)
    end
  end)
end

-- ── providers ──

local providers = require("providers")

-- init.lua reads these off whichever backend the user picked, so a new entry
-- that forgets one would only blow up mid request, against the live server.
case("providers_carry_what_init_consumes", function()
  for name, p in pairs(providers) do
    for _, field in ipairs({ "label", "endpoint", "env", "auth_header", "tool" }) do
      assert(type(p[field]) == "string", name .. " is missing " .. field)
    end
    eq(p.arguments(QUERY, 5).query, QUERY, name .. " must pass the query through")
  end
end)

-- Each server names the result count differently and quietly falls back to
-- its own default when the argument it does not know shows up.
case("providers_count_argument_matches_the_backend", function()
  eq(providers.exa.arguments(QUERY, 5).numResults, 5)
  eq(providers.youcom.arguments(QUERY, 5).count, 5)
  eq(providers.youcom.arguments(QUERY, 5).numResults, nil)
end)

-- ── handler ──

local th = require("makima.test_helpers")
local EXA = providers.exa
local API_KEY = "test-key"
local SEARCH_RESULT = "Rust has tokio and smol"
local THROTTLED_BODY = "slow down"
local CONNECT_ERR = "could not connect"
local NUM_RESULTS = 3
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

local websearch
local register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  websearch = spec
end
load_plugin()
makima.api.register_tool = register_tool

-- Runs the real handler with `makima.net.request` answering {resp, err} and
-- {env} as the environment; returns its result and the request it sent.
local function search(resp, err, env)
  local request = makima.net.request
  local result, sent
  makima.net.request = function(url, opts)
    sent = { url = url, opts = opts }
    return resp, err
  end
  local ok, run_err = pcall(th.with_env, env or {}, function()
    result = websearch.handler({ query = QUERY, num_results = NUM_RESULTS }, TOOL_CTX)
  end)
  makima.net.request = request
  assert(ok, run_err)
  return result, sent
end

case("handler_posts_the_query_with_the_key_and_returns_the_text", function()
  local result, sent = search({ status = 200, body = make_sse(SEARCH_RESULT) }, nil, { [EXA.env] = API_KEY })
  eq(result.is_error, nil)
  eq(result.llm_output, SEARCH_RESULT)
  eq(sent.url, EXA.endpoint)
  eq(sent.opts.method, "POST")
  eq(sent.opts.headers[EXA.auth_header], API_KEY)
  local call = makima.json.decode(sent.opts.body)
  eq(call.method, "tools/call")
  eq(call.params.name, EXA.tool)
  eq(call.params.arguments.query, QUERY)
  eq(call.params.arguments.numResults, NUM_RESULTS)
end)

case("handler_without_a_key_sends_no_auth_header", function()
  local _, sent = search({ status = 200, body = make_sse(SEARCH_RESULT) }, nil, { [EXA.env] = "  " })
  eq(sent.opts.headers[EXA.auth_header], nil)
end)

case("handler_reports_an_error_status_with_the_body", function()
  local result = search({ status = 429, body = THROTTLED_BODY })
  eq(result.is_error, true)
  eq(result.llm_output, "error: HTTP 429: " .. THROTTLED_BODY)
end)

case("handler_reports_empty_results", function()
  local result = search({ status = 200, body = "" })
  eq(result.is_error, nil)
  eq(result.llm_output, NO_RESULTS_MSG)
end)

case("handler_reports_a_failed_request", function()
  local result = search(nil, CONNECT_ERR)
  eq(result.is_error, true)
  eq(result.llm_output, "error: " .. CONNECT_ERR)
end)

if #failures > 0 then
  error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
end
