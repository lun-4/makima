-- Drives the view_image handler on its error paths and the pass-through
-- path. Downscaling and gif re-encoding are covered by the view_image tests
-- in makima-lua/tests/plugin_host/dispatch.rs.

local shorten_path = require("makima.shorten_path")
local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local TINY_PNG_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
local PATH_REQUIRED = "error: path is required"
-- The 1x1 PNG's single IDAT chunk: 33 bytes of signature and IHDR, then its
-- length and tag.
local IDAT_DATA_START = 42
local IDAT_DATA_LEN = 13

local view_image
local register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  view_image = spec
end
load_plugin()
makima.api.register_tool = register_tool

local TOOL_CTX = {
  resolve_path = function(_, path)
    return makima.fs.abspath(path)
  end,
}

local function in_tmpdir(fn)
  local dir = th.mktmpdir("view_image_spec")
  local ok, err = pcall(fn, dir)
  th.rmtree(dir)
  assert(ok, err)
end

local function view(path)
  return view_image.handler({ path = path }, TOOL_CTX)
end

case("handler_returns_a_small_png_as_is", function()
  in_tmpdir(function(dir)
    local path = makima.fs.joinpath(dir, "tiny.png")
    makima.fs.write(path, assert(makima.base64.decode(TINY_PNG_B64)))
    local result = view(path)
    eq(result.is_error, nil)
    eq(result.llm_output, "[image: " .. shorten_path(path) .. " 1KB 1x1]")
    eq(result.image.media_type, "image/png")
    eq(result.image.data, TINY_PNG_B64)
  end)
end)

case("handler_rejects_a_png_with_corrupt_pixel_data", function()
  in_tmpdir(function(dir)
    local path = makima.fs.joinpath(dir, "corrupt.png")
    local bytes = assert(makima.base64.decode(TINY_PNG_B64))
    makima.fs.write(
      path,
      bytes:sub(1, IDAT_DATA_START - 1) .. string.rep("\0", IDAT_DATA_LEN) .. bytes:sub(IDAT_DATA_START + IDAT_DATA_LEN)
    )
    local result = view(path)
    eq(result.is_error, true)
    th.has(result.llm_output, "cannot decode " .. path)
  end)
end)

case("handler_rejects_a_missing_path_and_a_directory", function()
  in_tmpdir(function(dir)
    local missing = makima.fs.joinpath(dir, "missing.png")
    eq(view(missing).llm_output, "error: path not found: " .. missing)
    eq(view(dir).llm_output, "error: " .. dir .. " is a directory")
  end)
end)

case("handler_requires_a_path", function()
  local result = view_image.handler({}, TOOL_CTX)
  eq(result.is_error, true)
  eq(result.llm_output, PATH_REQUIRED)
end)

th.report()
