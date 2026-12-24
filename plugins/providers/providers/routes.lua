-- How a provider whose credentials come from elsewhere, such as the
-- Aperture gateway or a custom `providers.toml` section, reaches a provider
-- implemented here. A route streams through a client: `base`, the base URL,
-- and `headers(extra)`, which carry the credentials. Listings also use
-- `get_json(ctx, url, extra)`; Google's listing reads `pool.current()`.
--
-- Route fields: `def` (curated models and the default `base_url`),
-- `stream(client, model, ctx, request, emit)` for descriptor {model}, an
-- optional `list_models(ctx, client)`, an optional `refuse(id)`, which returns
-- the error for an id that no model has, and `upstream`, its entry in
-- `upstreams.lua`. A provider that builds its own spec and sets `own_route` there
-- exports its `ROUTE`.

local compat = require("providers.openai_compat")
local local_server = require("providers.local_server")
local upstreams = require("providers.upstreams")

local M = {}

-- What a provider of each `upstreams.lua` kind is built from its `def`: the
-- spec `init.lua` registers, and the stream its route uses.
M.KINDS = {
  compat = {
    provider = compat.provider,
    stream = compat.stream,
  },
  ["local"] = {
    provider = local_server.provider,
    stream = function(def, client, model, ctx, request, emit)
      local data = type(model.provider_data) == "table" and model.provider_data or {}
      return local_server.stream(def, client, {}, ctx, request, emit, data.thinking_fields)
    end,
  },
}

local function kind_route(kind, def)
  return {
    def = def,
    stream = function(client, model, ctx, request, emit)
      return kind.stream(def, client, model, ctx, request, emit)
    end,
  }
end

-- Routes by provider id: a kind's route, or the module's own `ROUTE`.
M.ROUTES = {}
for _, upstream in ipairs(upstreams) do
  local kind = M.KINDS[upstream.kind]
  if kind or upstream.own_route then
    local module = require("providers." .. upstream.module)
    local route = kind and kind_route(kind, module.def) or module.ROUTE
    route.upstream = upstream
    M.ROUTES[route.def.id] = route
  end
end

return M
