-- Drives the load of the saved splash. Files are stubbed and tasks run at
-- once, so a repair has happened by the time the plugin has loaded.

local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has

local READ_ERR = "Input/output error (os error 5)"

-- Loads the plugin with {content} as the saved selection and returns what it
-- wrote over the file, or nil. Without {content} the file exists, but reading
-- it fails.
local function load_with_selection(content)
  local written
  local stubs = {
    [makima.fs] = {
      read = function()
        if not content or not utf8.len(content) then
          return nil, READ_ERR
        end
        return content
      end,
      read_bytes = function()
        if not content then
          return nil, READ_ERR
        end
        return buffer.fromstring(content)
      end,
      metadata = function()
        return { size = 1, is_file = true, is_dir = false }
      end,
      mkdir = function()
        return true
      end,
      atomic_write = function(_, text)
        written = text
        return true
      end,
    },
    [makima.env] = {
      state_dir = function()
        return "/state"
      end,
    },
    [makima.async] = {
      run = function(fn)
        fn()
      end,
    },
    -- A plugin may call these once, and each case loads it again.
    [makima.api] = {
      register_options = function()
        return {}
      end,
      register_command = function() end,
    },
  }
  local originals = {}
  for namespace, functions in pairs(stubs) do
    originals[namespace] = {}
    for name, stub in pairs(functions) do
      originals[namespace][name] = namespace[name]
      namespace[name] = stub
    end
  end
  local ok, err = pcall(function()
    load_plugin()
  end)
  for namespace, functions in pairs(originals) do
    for name, original in pairs(functions) do
      namespace[name] = original
    end
  end
  assert(ok, tostring(err))
  return written
end

case("a_failed_read_leaves_the_selection_alone", function()
  eq(load_with_selection(nil), nil)
end)

case("a_valid_selection_is_not_rewritten", function()
  eq(load_with_selection('{"name":"aurora"}'), nil)
end)

for name, content in pairs({
  not_utf8 = "\255\254",
  not_utf8_in_a_name = '{"name":"\255"}',
  not_json = "{",
  no_name = "{}",
}) do
  case("a_broken_selection_is_repaired_" .. name, function()
    has(load_with_selection(content) or "", '"default"')
  end)
end

th.report()
