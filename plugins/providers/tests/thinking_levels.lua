-- What a descriptor says each thinking setting is sent as, against what the
-- requests of the instance prepared with it carry.

local anthropic = require("providers.anthropic_provider")
local aperture = require("providers.aperture")
local catalog = require("providers.catalog")
local claude_agent = require("providers.claude_agent")
local claude_code = require("providers.claude_code")
local conversations = require("providers.claude_agent_conversations")
local copilot = require("providers.copilot")
local custom = require("providers.custom")
local google = require("providers.google")
local llama_cpp = require("providers.llama_cpp")
local local_server = require("providers.local_server")
local openai = require("providers.openai")
local openrouter = require("providers.openrouter")
local routes = require("providers.routes")
local stencil = require("providers.stencil")
local t = require("makima.test_helpers")
local tensorx = require("providers.tensorx")
local thinking = require("providers.thinking")
local upstreams = require("providers.upstreams")
local vertex = require("providers.vertex")

local KEY = "k"
local FAR_FUTURE = 9007199254740991
local ENDPOINT = "https://api.example.invalid"
local BUDGETS = { 1, 5000, 1000000 }
-- Answers every token exchange, endpoint lookup and stream.
local REPLY = assert(makima.json.encode({
  access_token = "token",
  expires_in = 3600,
  data = { viewer = { copilotEndpoints = { api = ENDPOINT } } },
}))

local SETTINGS = { off = { kind = "off" }, adaptive = { kind = "adaptive" } }
for _, level in ipairs(thinking.LEVELS) do
  SETTINGS[level] = { kind = "effort", level = level }
end

local function request(model, setting)
  return {
    model = {
      id = model.id,
      max_output_tokens = model.max_output_tokens,
      context_window = model.context_window,
      provider_data = model.provider_data,
    },
    system = "sys",
    messages = { { role = "user", content = { { type = "text", text = "hi" } } } },
    tools = {},
    thinking = setting,
    fast = false,
  }
end

-- What {body} says about thinking in any API's words, or nil when nothing.
local function carried(body)
  local gemini = body.generationConfig and body.generationConfig.thinkingConfig
  if gemini then
    local level = gemini.thinkingLevel and gemini.thinkingLevel:lower()
    return level or gemini.thinkingBudget == 0 and "off" or gemini.thinkingBudget or "adaptive"
  end
  local effort = body.reasoning_effort or (body.reasoning or body.output_config or {}).effort
  if effort then
    return effort == thinking.OFF and "off" or effort
  end
  local tokens = body.thinking_budget_tokens
  if tokens then
    return tokens == 0 and "off" or tokens == -1 and "adaptive" or tokens
  end
  local toggle = body.thinking
  if toggle == nil and body.chat_template_kwargs then
    toggle = body.chat_template_kwargs.thinking
  end
  if type(toggle) == "table" then
    return toggle.budget_tokens or (toggle.type == "disabled" and "off" or "adaptive")
  elseif toggle ~= nil then
    return toggle and "adaptive" or "off"
  end
end

-- Checks that {levels} name what {sent}`(setting)` answers for every setting.
local function agree(label, levels, sent)
  for name, setting in pairs(SETTINGS) do
    t.eq(sent(setting), levels[name], label .. " " .. name)
  end
  for _, tokens in ipairs(BUDGETS) do
    local resolved = assert(makima.model.resolve_thinking({ thinking = tokens, thinking_levels = levels }))
    t.eq(sent({ kind = "budget", tokens = tokens }), resolved.sends, label .. " " .. tokens .. " tokens")
  end
end

-- Streams every setting through {spec}'s instance for {info}, as the host
-- does once discovery has described the model as {discovered} (default
-- {info}). Returns the levels its descriptor declares, after checking each
-- request against them.
local function checked(label, spec, info, opts, discovered)
  local ctx = t.provider_ctx({}, opts.saved)
  function ctx.send(sent)
    ctx.requests[#ctx.requests + 1] = sent
    return t.response({ REPLY })
  end
  local levels
  t.with_env(opts.env or {}, function()
    local instance, model = spec.prepare(ctx, table.clone(info), opts.config or {})
    assert(instance, model)
    if discovered then
      model = select(2, spec.prepare(ctx, discovered, opts.config or {}))
    end
    levels = model.thinking_levels
    if levels then
      agree(label, levels, function(setting)
        instance.stream(ctx, request(model, setting), t.recorder())
        -- Saying nothing leaves the level to the API, or thinking off.
        return carried(makima.json.decode(ctx.requests[#ctx.requests].body))
          or (setting.kind == "off" and levels.off ~= "adaptive" and "off")
          or "adaptive"
      end)
    end
  end)
  return levels
end

-- The names a frontend offers for {levels}.
local function offered(levels)
  local names = {}
  for i, level in ipairs(assert(makima.model.resolve_thinking({ thinking_levels = levels })).levels) do
    names[i] = level.name
  end
  return table.concat(names, " ")
end

local ANTHROPIC = { env = { ANTHROPIC_API_KEY = KEY } }
local BEDROCK = { env = { CLAUDE_CODE_USE_BEDROCK = "1", AWS_REGION = "us-east-1", AWS_BEARER_TOKEN_BEDROCK = KEY } }
local OPENAI = { env = { OPENAI_API_KEY = KEY } }
local CHATGPT = { saved = { access = "a", refresh = "r", expires = FAR_FUTURE, account_id = "account" } }
local ALWAYS_ON = "adaptive minimal low medium high xhigh max"
local ALL = "off " .. ALWAYS_ON

t.case("every_curated_model_that_thinks_declares_the_levels_it_sends", function()
  local own = {
    anthropic_provider = ANTHROPIC,
    commandcode = { env = { COMMANDCODE_API_KEY = KEY } },
    openai = OPENAI,
    google = { env = { GEMINI_API_KEY = KEY } },
    vertex = { env = { GOOGLE_CLOUD_PROJECT = "project" } },
    stencil = { saved = { access = "a", refresh = "r", expires = FAR_FUTURE } },
  }
  for _, upstream in ipairs(upstreams) do
    local module = require("providers." .. upstream.module)
    local compat = upstream.kind == "compat"
    -- The others have no curated models.
    local opts = compat and { env = { [module.def.env] = KEY } } or own[upstream.module]
    if opts then
      local spec = compat and routes.KINDS.compat.provider(module.def) or module.provider()
      for _, model in ipairs(spec.models or {}) do
        local label = spec.id .. "/" .. model.id
        t.eq(checked(label, spec, { id = model.id }, opts) ~= nil, model.supports_thinking, label)
      end
    end
  end
end)

t.case("a_standard_model_offers_its_levels_without_adaptive", function()
  local levels = checked("gpt", openai.provider(), { id = "gpt-5.5" }, OPENAI)
  t.eq(offered(levels), "off minimal low medium high")
  t.eq(levels.adaptive, "medium")
  t.eq(levels.max, "high")
end)

t.case("claude_offers_adaptive_only_where_its_api_has_it", function()
  local spec = anthropic.provider()
  for id, names in pairs({
    ["claude-opus-5-6"] = "adaptive low medium high xhigh max",
    ["claude-sonnet-5-6-1m"] = "adaptive low medium high xhigh max",
    ["claude-haiku-5-5"] = "off adaptive low medium high xhigh max",
    ["claude-opus-5-5"] = "adaptive low medium high xhigh max",
    ["claude-sonnet-5"] = "off adaptive low medium high xhigh max",
    ["claude-opus-4-7"] = "off adaptive low medium high xhigh max",
    ["claude-sonnet-4-6"] = ALL,
    ["claude-sonnet-4-5-20250929"] = "off minimal low medium high xhigh max",
    ["claude-opus-4-20250514"] = "off minimal low medium high xhigh max",
    ["claude-3-7-sonnet-20250219"] = "off minimal low medium high xhigh max",
  }) do
    t.eq(offered(checked(id, spec, { id = id }, ANTHROPIC)), names, id)
  end
end)

t.case("bedrock_ids_are_read_as_the_claude_model_they_name", function()
  local spec = anthropic.provider()
  for bedrock_id, id in pairs({
    ["us.anthropic.claude-opus-4-8"] = "claude-opus-4-8",
    ["global.anthropic.claude-opus-5-5-v1:0"] = "claude-opus-5-5",
    ["us.anthropic.claude-haiku-5-5"] = "claude-haiku-5-5",
    ["anthropic.claude-opus-4-6-v1"] = "claude-opus-4-6",
    ["us.anthropic.claude-sonnet-4-5-20250929-v1:0"] = "claude-sonnet-4-5",
    ["anthropic.claude-opus-4-20250514-v1:0"] = "claude-opus-4-20250514",
  }) do
    local names = offered(checked(id, spec, { id = id }, ANTHROPIC))
    t.eq(offered(checked(bedrock_id, spec, { id = bedrock_id }, BEDROCK)), names, bedrock_id)
  end
end)

t.case("bedrock_offers_the_levels_of_the_model_it_calls", function()
  local env = table.clone(BEDROCK.env)
  env.ANTHROPIC_MODEL = "us.anthropic.claude-haiku-4-5-20251001-v1:0"
  local levels = checked("override", anthropic.provider(), { id = "claude-opus-5-6" }, { env = env })
  t.eq(offered(levels), "off minimal low medium high xhigh max")
  t.eq(levels.max, 32000)
end)

t.case("a_token_budget_model_says_how_many_tokens_a_level_is", function()
  local spec = google.provider()
  local levels = checked("gemini", spec, { id = "gemini-2.5-pro" }, { env = { GEMINI_API_KEY = KEY } })
  t.eq(offered(levels), ALWAYS_ON)
  t.eq(levels.high, 19660)
  t.eq(levels.max_budget, 32768)
end)

t.case("gemini_offers_off_only_where_it_works", function()
  local spec = google.provider()
  for id, names in pairs({
    ["gemini-2.5-flash-lite"] = ALL,
    ["gemini-2.5-flash"] = ALWAYS_ON,
    ["gemini-3.8-flash"] = "adaptive low medium high",
    ["gemini-4-hydrogen"] = "adaptive low medium high",
  }) do
    t.eq(offered(checked(id, spec, { id = id }, { env = { GEMINI_API_KEY = KEY } })), names, id)
  end
end)

t.case("a_listing_restricts_the_levels", function()
  local spec = routes.KINDS.compat.provider(openrouter.def)
  local env = { env = { OPENROUTER_API_KEY = KEY } }
  local function levels(reasoning)
    return offered(checked("openrouter", spec, { id = "vendor/model", provider_data = reasoning }, env))
  end
  t.eq(levels(nil), "off low medium high")
  t.eq(levels({ efforts = { "high", "xhigh" }, default_enabled = true }), "off high xhigh")
  t.eq(levels({ efforts = { "low", "high" }, mandatory = true }), "low high")
end)

t.case("requests_follow_the_model_after_discovery", function()
  local compat = routes.KINDS.compat.provider
  for label, case in pairs({
    openrouter = {
      compat(openrouter.def),
      { env = { OPENROUTER_API_KEY = KEY } },
      { id = "vendor/model", provider_data = { efforts = { "xhigh" }, default_enabled = true } },
      "off xhigh",
    },
    tensorx = {
      compat(tensorx.def),
      { env = { TENSORX_API_KEY = KEY } },
      { id = "vendor/model", supports_thinking = true, provider_data = { reasoning_effort = true } },
      "off low medium high",
    },
    openai = {
      openai.provider(),
      CHATGPT,
      { id = "gpt-5.6-sol", provider_data = { efforts = { "low", "max" }, adaptive = "low", off = false } },
      "low max",
    },
    copilot = {
      copilot.provider(),
      { env = { GH_COPILOT_TOKEN = KEY } },
      {
        id = "gpt-5.5",
        supports_thinking = true,
        provider_data = { route = "responses", efforts = { "low", "xhigh" }, adaptive_thinking = true },
      },
      "off adaptive low xhigh",
    },
  }) do
    local spec, opts, discovered, names = table.unpack(case)
    t.eq(offered(checked(label, spec, { id = discovered.id }, opts, discovered)), names, label)
  end
end)

t.case("copilot_claude_takes_the_levels_its_listing_declares", function()
  for label, case in pairs({
    budgets = { "claude-sonnet-4.5", { "high" }, "off minimal low medium high xhigh max" },
    declared = { "claude-opus-4.7", { "medium", "xhigh" }, "off adaptive medium xhigh" },
    undeclared = { "claude-opus-4.7", {}, "off adaptive low medium high" },
  }) do
    local id, efforts, names = table.unpack(case)
    local info = { id = id, supports_thinking = true, provider_data = { route = "messages", efforts = efforts } }
    local levels = checked(label, copilot.provider(), info, { env = { GH_COPILOT_TOKEN = KEY } })
    t.eq(offered(levels), names, label)
  end
end)

t.case("a_local_server_declares_what_its_protocol_takes", function()
  local function levels(protocol)
    local opts = { env = { LLAMA_CPP_HOST = ENDPOINT }, config = { protocol = protocol } }
    return checked("llama.cpp", local_server.provider(llama_cpp.def), { id = "model" }, opts)
  end
  t.eq(offered(levels("openai")), ALL)
  t.eq(offered(levels("openai-responses")), "off minimal low medium high")
end)

t.case("claude_code_starts_with_the_levels_declared_for_it", function()
  local levels = claude_agent.MODELS[1].thinking_levels
  agree("claude", levels, function(setting)
    local sent = { model = claude_agent.MODELS[1], thinking = setting }
    local effort = conversations.effort(sent)
    local args = table.concat(claude_code.args({ thinking = conversations.thinking(sent), effort = effort }), " ")
    return effort
      or tonumber(args:match("%-%-max%-thinking%-tokens=(%d+)"))
      or args:match("%-%-thinking=disabled") and "off"
      or "adaptive"
  end)
  t.eq(offered(levels), "off adaptive low medium high xhigh max")
end)

t.case("a_custom_model_declares_what_its_protocol_or_thinking_fields_take", function()
  local function levels(protocol, fields)
    local section = {
      protocol = protocol,
      base_url = ENDPOINT,
      models = { { id = "model", supports_thinking = true, thinking_fields = fields } },
    }
    local opts = { env = { PROXY_API_KEY = KEY }, config = section }
    return checked(protocol, custom.provider("proxy", section), { id = "model" }, opts)
  end
  t.eq(offered(levels("openai")), "off minimal low medium high")
  t.eq(offered(levels("openai-responses")), "off minimal low medium high")
  t.eq(offered(levels("anthropic")), ALL)
  local fields = { off = { reasoning_effort = "none" }, high = { reasoning_effort = "high" } }
  t.eq(offered(levels("openai", fields)), "off adaptive high")
  local toggle = { off = { thinking = { type = "disabled" } }, adaptive = { thinking = { type = "enabled" } } }
  t.eq(offered(levels("openai", toggle)), "off adaptive")
end)

t.case("a_catalog_model_declares_what_its_protocol_takes", function()
  local cache = catalog.new()
  local models = { ["claude-sonnet-4-5"] = { reasoning = true }, plain = { reasoning = false } }
  cache.index = {
    chat = { name = "Chat", env = { "KEY" }, npm = "@ai-sdk/openai-compatible", api = ENDPOINT, models = models },
    messages = { name = "Messages", env = { "KEY" }, npm = "@ai-sdk/anthropic", api = ENDPOINT, models = models },
  }
  cache.mtime = makima.time.now().secs
  local function levels(id, model)
    return checked(id, catalog.provider(cache, id), { id = model }, { env = { KEY = KEY } })
  end
  t.eq(offered(levels("chat", "claude-sonnet-4-5")), "off low medium high")
  t.eq(offered(levels("messages", "claude-sonnet-4-5")), "off minimal low medium high xhigh max")
  t.eq(levels("chat", "plain"), nil)
end)

t.case("a_gateway_model_declares_what_its_upstream_takes", function()
  local opts = { env = { APERTURE_HOST = ENDPOINT }, config = {} }
  local function levels(id)
    return checked(id, aperture.provider(), { id = id }, opts)
  end
  t.eq(offered(levels("anthropic/claude-sonnet-4-5")), "off minimal low medium high xhigh max")
  t.eq(offered(levels("google/gemini-2.5-pro")), ALWAYS_ON)
  t.eq(offered(levels("zai/glm-5.2")), "off high xhigh")
  t.eq(levels("unknown/model"), nil)
end)

t.report()
