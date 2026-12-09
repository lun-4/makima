local REGISTRY = "splash"
local SPLASHES = { "aurora", "caustics", "kaleidoscope", "matrix", "metaballs", "voronoi" }

local default = require("splash.default")
makima.api.declare_slot("splash.render", default.render)
makima.store.register(REGISTRY, "default", {
  label = "default",
  description = default.description,
  renderer = default.render,
})

for _, name in ipairs(SPLASHES) do
  local module = require("splash." .. name)
  makima.store.register(REGISTRY, name, {
    label = name,
    description = module.description,
    renderer = module.render,
  })
end

return { render = default.render }
