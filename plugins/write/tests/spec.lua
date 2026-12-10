local shorten_path = require("makima.shorten_path")
local th = require("makima.test_helpers")
local case, eq, same = th.case, th.eq, th.same

local FILE_NAME = "file.txt"
local LONG_LINE_BYTES = 2000
local PATH_REQUIRED = "error: path is required"
local CONTENT_REQUIRED = "error: content is required"

local write
local register_tool = makima.api.register_tool
makima.api.register_tool = function(spec)
  write = spec
end
load_plugin()
makima.api.register_tool = register_tool

local function tool_ctx()
  local ctx = { recorded = {} }
  function ctx:resolve_path(path)
    return makima.fs.abspath(path)
  end
  function ctx:record_read(path)
    self.recorded[#self.recorded + 1] = path
  end
  function ctx:output_mode()
    return "compact"
  end
  function ctx:config(_, default)
    return default
  end
  function ctx:tool_output_lines()
    return {}
  end
  return ctx
end

local function in_tmpdir(fn)
  local dir = th.mktmpdir("write_spec")
  local ok, err = pcall(fn, dir)
  th.rmtree(dir)
  assert(ok, err)
end

local function entry_names(dir)
  local names = {}
  for _, entry in ipairs(makima.fs.dir(dir)) do
    names[#names + 1] = entry[1]
  end
  table.sort(names)
  return names
end

local CONTENT_CASES = {
  { name = "empty", content = "" },
  { name = "trailing_newline", content = "line\n" },
  { name = "no_trailing_newline", content = "line" },
  { name = "tabs_and_backslashes", content = "tab\there\nnewline\n\\backslash\n" },
}

for _, c in ipairs(CONTENT_CASES) do
  case("handler_writes_content_exactly_" .. c.name, function()
    in_tmpdir(function(dir)
      local path = makima.fs.joinpath(dir, FILE_NAME)
      local result = write.handler({ path = path, content = c.content }, tool_ctx())
      eq(result.is_error, nil)
      eq(makima.fs.read(path), c.content)
    end)
  end)
end

case("handler_creates_missing_parent_dirs_and_records_the_read", function()
  in_tmpdir(function(dir)
    local path = makima.fs.joinpath(dir, "a/b/c/" .. FILE_NAME)
    local ctx = tool_ctx()
    local result = write.handler({ path = path, content = "nested" }, ctx)
    eq(result.llm_output, "wrote 6 bytes to " .. shorten_path(path))
    eq(result.written_path, path)
    eq(makima.fs.read(path), "nested")
    same(ctx.recorded, { path })
  end)
end)

case("handler_overwrites_atomically_without_leftovers", function()
  in_tmpdir(function(dir)
    local path = makima.fs.joinpath(dir, FILE_NAME)
    write.handler({ path = path, content = "first" }, tool_ctx())
    write.handler({ path = path, content = "second" }, tool_ctx())
    eq(makima.fs.read(path), "second")
    same(entry_names(dir), { FILE_NAME })
  end)
end)

case("handler_refuses_to_drop_a_line_read_could_not_show", function()
  in_tmpdir(function(dir)
    local path = makima.fs.joinpath(dir, FILE_NAME)
    local before = string.rep("x", LONG_LINE_BYTES) .. "\n"
    write.handler({ path = path, content = before }, tool_ctx())
    local result = write.handler({ path = path, content = "short\n" }, tool_ctx())
    eq(result.is_error, true)
    eq(makima.fs.read(path), before)
  end)
end)

case("handler_requires_path_and_content", function()
  eq(write.handler({ content = "" }, tool_ctx()).llm_output, PATH_REQUIRED)
  eq(write.handler({ path = FILE_NAME }, tool_ctx()).llm_output, CONTENT_REQUIRED)
end)

th.report()
