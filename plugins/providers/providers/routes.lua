-- How a provider whose credentials come from elsewhere, such as the
-- Aperture gateway or a custom `providers.toml` section, reaches a provider
-- implemented here. A route streams through a client: `base`, the base URL,
-- and `headers(extra)`, which carry the credentials. Listings also use
-- `get_json(ctx, url, extra)`; Google's listing reads `pool.current()`.
--
-- Route fields: `def` (curated models and the default `base_url`),
-- `stream(client, model, ctx, request, emit)` for descriptor {model}, an
-- optional `list_models(ctx, client)`, and `upstream`, its entry in
-- `upstreams.lua`.

local anthropic = require("providers.anthropic_provider")
local codec = require("providers.anthropic")
local compat = require("providers.openai_compat")
local google = require("providers.google")
local local_server = require("providers.local_server")
local upstreams = require("providers.upstreams")

local M = {}

local function compat_route(def)
  return {
    def = def,
    stream = function(client, model, ctx, request, emit)
      return compat.stream(def, client, model, ctx, request, emit)
    end,
  }
end

local function local_route(def)
  return {
    def = def,
    stream = function(client, model, ctx, request, emit)
      local data = type(model.provider_data) == "table" and model.provider_data or {}
      return local_server.stream(def, client, {}, ctx, request, emit, data.thinking_fields)
    end,
  }
end

-- The Messages API wants the bare origin and its version header.
local function messages_api(client)
  return {
    base = anthropic.origin(client.base),
    headers = client.headers,
    get_json = function(ctx, url, extra)
      local headers = table.clone(extra or {})
      headers["anthropic-version"] = codec.API_VERSION
      return client.get_json(ctx, url, headers)
    end,
  }
end

-- Routes of the providers that build their own spec, by module.
local OWN_ROUTES = {
  anthropic_provider = {
    def = anthropic.def,
    stream = function(client, model, ctx, request, emit)
      return anthropic.stream(messages_api(client), model, ctx, request, emit)
    end,
    list_models = function(ctx, client)
      return anthropic.list_models(ctx, messages_api(client))
    end,
  },
  google = {
    def = google.def,
    stream = function(client, _, ctx, request, emit)
      return google.stream(client, ctx, request, emit)
    end,
    list_models = google.def.list_models,
  },
}

local ROUTE_KINDS = { compat = compat_route, ["local"] = local_route }

-- Routes by provider id.
M.ROUTES = {}
for _, upstream in ipairs(upstreams) do
  local make = ROUTE_KINDS[upstream.kind]
  local route = make and make(require("providers." .. upstream.module).def) or OWN_ROUTES[upstream.module]
  if route then
    route.upstream = upstream
    M.ROUTES[route.def.id] = route
  end
end

return M
