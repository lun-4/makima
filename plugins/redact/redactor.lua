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

local ASSIGNMENT = "%f[%w_]([%w_]+)([\"']?%s*[:=]=?%s*)[\"'`]?"
local VALUE_CHARS = "^[^%s\"'`,;<>(){}%[%]\\]+"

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

local function is_path(value)
  return value:match("^[/~%.]") ~= nil or value:match("^%a:[/\\]") ~= nil
end

local function is_random(value, in_code)
  if value:find(PREFIX, 1, true) or value:find("$", 1, true) or is_path(value) or not value:find("%a") then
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
  return setmetatable({ key = key, values = {}, placeholders = {}, ordered = {} }, Redactor)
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
  -- The longest first, or a secret inside another one would leave the rest of
  -- that one behind.
  local at = 1
  while self.ordered[at] and #self.ordered[at] >= #value do
    at = at + 1
  end
  table.insert(self.ordered, at, value)
end

-- Learns the variables in {environ} that hold secrets.
function Redactor:learn_environment(environ, extra_names)
  for name, value in pairs(environ) do
    local known = extra_names[name] and value ~= ""
    local random = is_random(value, false) or (#value >= MIN_LETTERS_ONLY and value:match("^%a+$") ~= nil)
    if known or (M.is_secret_name(name) and random) then
      self:learn(name, value)
    end
  end
end

function Redactor:learn_assignments(text)
  local at = 1
  while true do
    local _, stop, name, separator = text:find(ASSIGNMENT, at)
    if not stop then
      return
    end
    -- On from the value and not from behind it, since it can hold another
    -- assignment: `https://host?token=...`.
    at = stop + 1
    if M.is_secret_name(name) then
      local value = text:match(VALUE_CHARS, at)
      local in_code = separator ~= "=" or name:find("%l") ~= nil
      if value and is_random(value, in_code) then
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

-- {text} without its private keys. One that is cut off counts up to the end.
-- The lines can have numbers in front, so a block is not kept to be put back.
function Redactor:hide_key_blocks(text)
  local start = text:find(KEY_BLOCK_BEGIN)
  if not start then
    return text
  end
  local pieces, at = {}, 1
  while start do
    local _, stop = text:find(KEY_BLOCK_END, start)
    stop = stop or #text
    pieces[#pieces + 1] = text:sub(at, start - 1)
    pieces[#pieces + 1] = self:placeholder(KEY_BLOCK_NAME, text:sub(start, stop))
    at = stop + 1
    start = text:find(KEY_BLOCK_BEGIN, at)
  end
  pieces[#pieces + 1] = text:sub(at)
  return table.concat(pieces)
end

local function replace_all(text, old, new)
  local start, stop = text:find(old, 1, true)
  if not start then
    return text
  end
  local pieces, at = {}, 1
  while start do
    pieces[#pieces + 1] = text:sub(at, start - 1)
    pieces[#pieces + 1] = new
    at = stop + 1
    start, stop = text:find(old, at, true)
  end
  pieces[#pieces + 1] = text:sub(at)
  return table.concat(pieces)
end

function Redactor:learn_from(text)
  self:learn_assignments(text)
  self:learn_tokens(text)
end

-- {text} with a placeholder for every secret known so far.
function Redactor:hide(text)
  text = self:hide_key_blocks(text)
  for _, value in ipairs(self.ordered) do
    text = replace_all(text, value, self.placeholders[value])
  end
  return text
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
