-- Finds secrets in text, puts a placeholder in the place of each, and puts the
-- secrets back.
--
-- A placeholder is one plain word, so it means nothing special in a shell, in
-- JSON or in a regex, and the permission rules read a command that holds one
-- like any other. It ends in a keyed hash: the same secret always gets the same
-- placeholder, and two secrets of one name never share one. The key is random
-- and stays in memory, so nobody can test guesses against the hash.

local M = {}

local ID_LENGTH = 12
local PREFIX = "__secret_"
local PLACEHOLDER = PREFIX .. "[%w_]-_" .. string.rep("%x", ID_LENGTH) .. "__"

-- What a name ends with when its value is a secret.
local SECRET_NAMES = {
  "key",
  "token",
  "secret",
  "password",
  "passwd",
  "passphrase",
  "credential",
  "credentials",
}
-- Endings of these names that are not secret after all.
local HARMLESS_NAMES = { "publickey", "primarykey", "foreignkey", "cachekey", "sortkey" }
-- On its own this is the name of any field.
local ANY_KEY = "key"

-- Tokens that show by their beginning what they are.
local TOKEN_PREFIXES = {
  "sk-",
  "sk_live_",
  "rk_live_",
  "ghp_",
  "gho_",
  "ghs_",
  "ghu_",
  "ghr_",
  "github_pat_",
  "glpat-",
  "xoxb-",
  "xoxp-",
  "xapp-",
  "AKIA",
  "ASIA",
  "AIza",
  "hf_",
  "npm_",
  "eyJ",
}
local TOKEN_CHARS = "^[%w_%-%.]+"
local MIN_TOKEN = 20

-- A value replaces every copy of itself, so a common word must never count as
-- one: `PASSWORD=postgres` would take that word out of everything the model
-- reads. Text that only looks like an assignment, as code does, has to look
-- more random than a line of a .env file.
local MIN_VALUE = 8
local MIN_VALUE_IN_CODE = 16
local MIN_DIGITS_IN_CODE = 3
local MIN_LETTERS_ONLY = 24

-- A name can hold a dash, as a header does: `x-api-key`.
local ASSIGNMENT = "%f[%w_]([%w_][%w_%-]*)([\"']?%s*[:=]=?%s*)([\"'`]?)"
-- A quoted value goes up to its quote on the same line, whatever it holds.
local QUOTED_VALUE = "^([^\n%s]+)%s"
local VALUE_CHARS = "^[^%s\"'`,;<>(){}%[%]\\]+"
-- A value in the query of a URL ends where the next parameter or the fragment
-- begins.
local QUERY_VALUE_CHARS = "^[^%s\"'`,;<>(){}%[%]\\&#]+"
local QUERY_START = "[?&]"
-- In an assignment of a shell, and outside single quotes, a value that begins
-- with a dollar or holds `${` or `$(` is a reference to a secret and not the
-- secret itself: `$TOKEN`, `"${TOKEN}"`, `$(pass show x)`. Any other dollar is
-- part of the secret, as `env`, `docker --env-file` and JSON, YAML, code and
-- the query of a URL expand nothing. Hiding a value such as `prefix$VAR` costs
-- little: a file gets it back as it was, and a command refuses it.
local REFERENCE_START = "^%$"
local EXPANSION = "%$[{(]"
local SHELL_SEPARATOR = "="
local LITERAL_QUOTE = "'"

local KEY_BLOCK_BEGIN = "%-%-%-%-%-BEGIN [%u%d ]-PRIVATE KEY%-%-%-%-%-"
local KEY_BLOCK_END = "%-%-%-%-%-END [%u%d ]-PRIVATE KEY%-%-%-%-%-"
local KEY_BLOCK_NAME = "PRIVATE_KEY"

-- What no shell that makima runs reads as anything but itself, quoted or not.
local SHELL_SAFE = "^[%w_%-%./+=:@]+$"

local UNKNOWN =
  "makima no longer knows the secret behind %s. Read the file or run the command that showed it again, and use the new placeholder."
local NOT_WHOLE = "%s stands for a whole private key, which cannot be put back. Use the file that holds it instead."
local NOT_SHELL_SAFE =
  "The secret behind %s has characters that a shell would interpret, so it is not put into a command. Let the command read it from its file or from the environment variable instead."

local function ends_with(text, ending)
  return text:sub(-#ending) == ending
end

function M.is_secret_name(name)
  name = name:gsub("%-", "_")
  local plain = name:lower():gsub("[_%d]+$", "")
  local joined = plain:gsub("_", "")
  if joined == ANY_KEY then
    return false
  end
  for _, harmless in ipairs(HARMLESS_NAMES) do
    if ends_with(joined, harmless) then
      return false
    end
  end
  for _, ending in ipairs(SECRET_NAMES) do
    if ends_with(plain, ending) then
      -- "monkey" ends with "key" as well, so a word has to begin there.
      local before = name:sub(1, #plain - #ending)
      local first = name:sub(#before + 1, #before + 1)
      if before == "" or before:sub(-1) == "_" or (first:match("%u") and before:match("%l$")) then
        return true
      end
      if ends_with(joined, "apikey") then
        return true
      end
    end
  end
  return false
end

local function count(text, class)
  return select(2, text:gsub(class, ""))
end

-- Some random values begin with a slash as well, so a path has to look like
-- one beyond its first character.
local function is_path(value)
  local rest = value:sub(2)
  local looks_like_path = rest:find("[/%.]") and not rest:find("[+=]")
  return (value:match("^[/~%.]") ~= nil and looks_like_path) or value:match("^%a:[/\\]") ~= nil
end

local function is_random(value, in_code)
  if value:find(PREFIX, 1, true) or is_path(value) or not value:find("%a") then
    return false
  end
  local digits = count(value, "%d")
  if in_code then
    return #value >= MIN_VALUE_IN_CODE and digits >= MIN_DIGITS_IN_CODE
  end
  return #value >= MIN_VALUE and digits > 0
end

local Redactor = {}
Redactor.__index = Redactor

function M.new(key)
  return setmetatable({ key = key, values = {}, placeholders = {}, learned = {} }, Redactor)
end

function Redactor:placeholder(name, value)
  local id = makima.crypto.hmac_sha256(self.key, value):gsub(".", function(byte)
    return string.format("%02x", byte:byte())
  end)
  return PREFIX .. name:gsub("[^%w_]", "_") .. "_" .. id:sub(1, ID_LENGTH) .. "__"
end

-- Hides {value} from now on.
function Redactor:learn(name, value)
  if self.placeholders[value] then
    return
  end
  local placeholder = self:placeholder(name, value)
  self.placeholders[value] = placeholder
  self.values[placeholder] = value
  self.learned[#self.learned + 1] = value
end

-- Learns the variables in {environ} that hold secrets.
function Redactor:learn_environment(environ, extra_names)
  for name, value in pairs(environ) do
    local known = extra_names[name] and #value >= MIN_VALUE
    local random = is_random(value, false) or (#value >= MIN_LETTERS_ONLY and value:match("^%a+$") ~= nil)
    if known or (M.is_secret_name(name) and random) then
      self:learn(name, value)
    end
  end
end

function Redactor:learn_assignments(text)
  local at = 1
  while true do
    local start, stop, name, separator, quote = text:find(ASSIGNMENT, at)
    if not stop then
      return
    end
    -- On from the value and not from behind it, since it can hold another
    -- assignment: `https://host?token=...`.
    at = stop + 1
    if M.is_secret_name(name) then
      local in_query = separator == SHELL_SEPARATOR
        and quote == ""
        and text:sub(start - 1, start - 1):match(QUERY_START)
      local value = quote ~= "" and text:match(QUOTED_VALUE:format(quote, quote), at)
        or text:match(in_query and QUERY_VALUE_CHARS or VALUE_CHARS, at)
      local in_code = separator ~= SHELL_SEPARATOR or name:find("%l") ~= nil
      local in_shell = separator == SHELL_SEPARATOR and not in_query and quote ~= LITERAL_QUOTE
      local written = value and text:sub(at, at + #value)
      local expands = value and in_shell and (written:find(REFERENCE_START) or written:find(EXPANSION))
      if value and not expands and is_random(value, in_code) then
        self:learn(name, value)
      end
    end
  end
end

function Redactor:learn_tokens(text)
  for _, prefix in ipairs(TOKEN_PREFIXES) do
    local start, stop = text:find(prefix, 1, true)
    while start do
      local inside_word = start > 1 and text:sub(start - 1, start - 1):match("[%w_]")
      local token = not inside_word and text:match(TOKEN_CHARS, start)
      if token and #token >= MIN_TOKEN and token:find("%d") then
        self:learn("TOKEN", (token:gsub("%.+$", "")))
        stop = start + #token - 1
      end
      start, stop = text:find(prefix, stop + 1, true)
    end
  end
  for user_info in text:gmatch("://([^%s/@\"']+)@") do
    local password = user_info:match(":(.+)$")
    if password and is_random(password, false) then
      self:learn("URL_PASSWORD", password)
    end
  end
end

-- {text} with a placeholder for every known value in it. Only what {text}
-- holds is replaced, never a placeholder that took the place of another value:
-- a value can be as short as `1`, and would break every placeholder with one.
-- Where two overlap, the one that begins first wins, and of two that begin
-- together the longer, or the rest of it would stay behind.
function Redactor:hide_values(text)
  local spans = {}
  for _, value in ipairs(self.learned) do
    local start, stop = text:find(value, 1, true)
    while start do
      spans[#spans + 1] = { start, stop, self.placeholders[value] }
      start, stop = text:find(value, stop + 1, true)
    end
  end
  if #spans == 0 then
    return text
  end
  table.sort(spans, function(a, b)
    return a[1] < b[1] or (a[1] == b[1] and a[2] > b[2])
  end)
  local pieces, at = {}, 1
  for _, span in ipairs(spans) do
    if span[1] >= at then
      pieces[#pieces + 1] = text:sub(at, span[1] - 1)
      pieces[#pieces + 1] = span[3]
      at = span[2] + 1
    end
  end
  pieces[#pieces + 1] = text:sub(at)
  return table.concat(pieces)
end

function Redactor:learn_from(text)
  self:learn_assignments(text)
  self:learn_tokens(text)
end

-- {text} with a placeholder for every secret known so far, and without its
-- private keys. A key that is cut off counts up to the end. The lines can have
-- numbers in front, so a block is not kept to be put back.
function Redactor:hide(text)
  local pieces, at = {}, 1
  local start = text:find(KEY_BLOCK_BEGIN)
  while start do
    local _, stop = text:find(KEY_BLOCK_END, start)
    stop = stop or #text
    pieces[#pieces + 1] = self:hide_values(text:sub(at, start - 1))
    pieces[#pieces + 1] = self:placeholder(KEY_BLOCK_NAME, text:sub(start, stop))
    at = stop + 1
    start = text:find(KEY_BLOCK_BEGIN, at)
  end
  pieces[#pieces + 1] = self:hide_values(text:sub(at))
  return table.concat(pieces)
end

function M.holds_private_key(text)
  return text:find(KEY_BLOCK_BEGIN) ~= nil
end

-- {text} with its secrets back, or nil and why one of them stays out. In a
-- command, {for_shell}, a secret must not be able to change what else runs.
function Redactor:reveal(text, for_shell)
  local refusal
  local revealed = text:gsub(PLACEHOLDER, function(placeholder)
    local value = self.values[placeholder]
    if not value then
      local is_block = placeholder:find(PREFIX .. KEY_BLOCK_NAME, 1, true) == 1
      refusal = refusal or string.format(is_block and NOT_WHOLE or UNKNOWN, placeholder)
    elseif for_shell and not value:match(SHELL_SAFE) then
      refusal = refusal or string.format(NOT_SHELL_SAFE, placeholder)
    end
    return value
  end)
  if refusal then
    return nil, refusal
  end
  return revealed
end

return M
