local catalog = require("providers.catalog")
local custom = require("providers.custom")
local http = require("providers.http")
local opencode = require("providers.opencode")
local routes = require("providers.routes")
local upstreams = require("providers.upstreams")

local registered = {}

-- Every provider registered here has its stream errors classed for retry.
local function register(spec)
  local prepare = spec.prepare
  spec.prepare = function(...)
    local results = table.pack(prepare(...))
    if type(results[1]) == "table" and results[1].stream then
      http.classify_stream(results[1])
    end
    return table.unpack(results, 1, results.n)
  end
  makima.api.register_provider(spec)
  registered[spec.id] = true
end

-- Providers the user defines: a bad one is logged and left out instead of
-- taking every provider down with it.
local function register_user(id, source, make_spec)
  local ok, err = pcall(function()
    register(make_spec())
  end)
  if not ok then
    makima.log.warn(string.format("%s: provider %s left out: %s", source, id, tostring(err)))
  end
end

for _, upstream in ipairs(upstreams) do
  local module = require("providers." .. upstream.module)
  local kind = routes.KINDS[upstream.kind]
  register(kind and kind.provider(module.def) or module.provider())
end
local claude_agent = require("providers.claude_agent")
register(
  claude_agent.provider(
    claude_agent.cache_path(claude_agent.CACHE_FILE),
    claude_agent.cache_path(claude_agent.WINDOWS_FILE)
  )
)
local river_pilot = require("providers.river_pilot")
register(river_pilot.provider(river_pilot.cache_path(river_pilot.CACHE_FILE)))

-- Seeded from the cache only, so startup never waits on the network.
local cache = catalog.new(catalog.cache_dir())
cache:load()
register(opencode.provider(cache, opencode.ZEN))
register(opencode.provider(cache, opencode.GO))

register(custom.creator(catalog.NOTES))

-- Sections with a protocol each win over a models.dev provider of the same
-- id but never over a built-in one. A built-in provider's section may name
-- a protocol of its own.
local sections = makima.api.startup_provider_config()
local ids = {}
for id, section in pairs(sections) do
  if section.protocol then
    ids[#ids + 1] = id
  end
end
table.sort(ids)
for _, id in ipairs(ids) do
  if not registered[id] then
    register_user(id, "providers.toml", function()
      return custom.provider(id, sections[id])
    end)
  end
end

for _, id in ipairs(cache:servable(registered)) do
  register(catalog.provider(cache, id))
end
