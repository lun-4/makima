-- String, URL and environment helpers the provider modules share.

local lines = require("makima.lines")

local M = {}

-- {text} without surrounding whitespace; "" for anything but a string.
function M.trim(text)
  return type(text) == "string" and lines.trim(text) or ""
end

-- {url} without trailing slashes, so a path join gives no double slash.
function M.strip_slash(url)
  return (url:gsub("/+$", ""))
end

-- {value} when it is a non-empty string, else nil.
function M.nonempty(value)
  return type(value) == "string" and value ~= "" and value or nil
end

-- {value} when it is a boolean, else nil. An `and value or nil` would turn
-- false into nil, which reads as "unknown" instead of "no".
function M.flag(value)
  if type(value) == "boolean" then
    return value
  end
  return nil
end

-- Environment variable {name}; unset and empty both read as nil.
function M.env(name)
  return M.nonempty(makima.uv.os_getenv(name))
end

return M
