-- The built-in providers `init.lua` registers first, in registration order,
-- which is auto-detect order: with no model chosen, the first provider that
-- has credentials supplies the default model.
--
-- `module` is under `providers.`. A `compat` module holds a `def` for
-- `openai_compat`, a `local` one a `def` for `local_server`; any other module
-- builds its own spec with `provider()`. Every compat and local provider, and
-- every `own_route` one (whose module exports `ROUTE`), also serve gateway and
-- custom-section models.
--
-- Aperture appends `gateway_prefix` (default `/v1`) to an upstream's base
-- URL: Anthropic rebuilds `/v1/messages` from the bare origin and Z.AI has
-- no `/v1` segment. Gemini puts the model in the path, where an encoded slash
-- would not survive, so it takes the `bare_id`.
return {
  { module = "anthropic_provider", gateway_prefix = "", own_route = true },
  { module = "openai" },
  { module = "copilot" },
  { module = "zai", kind = "compat", gateway_prefix = "" },
  { module = "synthetic", kind = "compat" },
  { module = "deepseek", kind = "compat" },
  { module = "regolo", kind = "compat" },
  { module = "google", gateway_prefix = "/v1beta", bare_id = true, own_route = true },
  { module = "vertex" },
  { module = "aperture" },
  { module = "mistral", kind = "compat" },
  { module = "openrouter", kind = "compat" },
  { module = "requesty", kind = "compat" },
  { module = "tensorx", kind = "compat" },
  { module = "fireworks_nexus", kind = "compat" },
  { module = "commandcode", own_route = true },
  { module = "stencil" },
  { module = "ollama", kind = "local" },
  { module = "llama_cpp", kind = "local" },
}
