local th = require("makima.test_helpers")
local case, eq, has = th.case, th.eq, th.has
local redactor = require("redactor")

local KEY = "test key"
local SECRET = "abcd1234efgh5678"

local function hidden(text)
  local secrets = redactor.new(KEY)
  secrets:learn_from(text)
  return secrets:hide(text), secrets
end

for _, c in ipairs({
  { "dotenv", "API_KEY=" .. SECRET },
  { "dotenv_short", "DB_PASSWORD=hunter22", "hunter22" },
  { "exported_and_quoted", "export GITHUB_TOKEN='" .. SECRET .. "'" },
  { "numbered_line_of_read", "12: API_KEY=" .. SECRET },
  { "json", '{"apiKey": "' .. SECRET .. '"}' },
  { "yaml", "client_secret: " .. SECRET },
  { "code", 'const accessToken = "' .. SECRET .. '"' },
  { "url_query", "https://host.example/path?token=" .. SECRET .. "&page=2" },
  { "url_password", "postgres://app:" .. SECRET .. "@db/main" },
  { "known_prefix", "key is ghp_" .. SECRET .. "wxyz.", "ghp_" .. SECRET .. "wxyz" },
  { "jwt", "Bearer eyJhbGciOi1.eyJzdWIi2.c2lnbmF0dXJl", "eyJhbGciOi1.eyJzdWIi2.c2lnbmF0dXJl" },
}) do
  case("hides_and_reveals_" .. c[1], function()
    local text, value = c[2], c[3] or SECRET
    local shown, secrets = hidden(text)
    eq(shown:find(value, 1, true), nil, shown)
    has(shown, "__secret_")
    eq(secrets:reveal(shown), text)
  end)
end

for _, text in ipairs({
  "token = parser.next_token2()",
  "API_KEY=process.env.API_KEY",
  "PASSWORD=postgres",
  "MONKEY=abcd1234efgh5678",
  "PUBLIC_KEY=abcd1234efgh5678",
  "SSH_KEY=/home/me/.ssh/id_ed25519",
  "TOKEN=$GITHUB_TOKEN_2",
  'API_KEY="${VAULT_API_KEY_1234}"',
  "MAX_TOKENS: 1234567890123456",
  '{"key": "abcd1234efgh5678"}',
  "commit 9171db1612aa00bb11cc22dd33ee44ff55667788",
}) do
  case("leaves_alone " .. text, function()
    eq((hidden(text)), text)
  end)
end

case("a_secret_is_hidden_wherever_it_shows_up_again", function()
  local _, secrets = hidden("API_KEY=" .. SECRET)
  eq(secrets:hide("curl -H 'X: " .. SECRET .. "'"):find(SECRET, 1, true), nil)
end)

case("a_longer_secret_goes_before_one_inside_it", function()
  local shown = hidden("A_KEY=" .. SECRET .. "\nB_KEY=" .. SECRET .. "-tail99")
  eq(shown:find("tail99", 1, true), nil, shown)
end)

case("a_placeholder_is_no_secret", function()
  local shown, secrets = hidden("API_KEY=" .. SECRET)
  secrets:learn_from(shown)
  eq(secrets:hide(shown), shown)
end)

case("a_private_key_is_hidden_and_not_put_back", function()
  local block = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNz\n-----END OPENSSH PRIVATE KEY-----"
  local shown, secrets = hidden("a\n" .. block .. "\nb")
  eq(shown:find("b3BlbnNz", 1, true), nil)
  has(shown, "a\n__secret_PRIVATE_KEY_")
  eq(shown:sub(-2), "\nb")
  local revealed, reason = secrets:reveal(shown)
  eq(revealed, nil)
  has(reason, "whole private key")
end)

case("a_private_key_that_is_cut_off_is_hidden_to_the_end", function()
  eq(hidden("-----BEGIN RSA PRIVATE KEY-----\nMIIEow"):find("MIIEow", 1, true), nil)
end)

case("an_unknown_placeholder_is_refused", function()
  local shown = hidden("API_KEY=" .. SECRET)
  local revealed, reason = redactor.new("another key"):reveal(shown)
  eq(revealed, nil)
  has(reason, "no longer knows")
end)

case("a_secret_cannot_change_a_command", function()
  local shown, secrets = hidden("API_KEY=abcd1234$(reboot)")
  eq(shown, "API_KEY=abcd1234$(reboot)", "an expansion is no value")
  secrets:learn("API_KEY", "abcd1234&reboot")
  shown = secrets:hide("abcd1234&reboot")
  eq(secrets:reveal(shown), "abcd1234&reboot", "a file takes it")
  local command, reason = secrets:reveal("curl " .. shown, true)
  eq(command, nil)
  has(reason, "a shell would interpret")
end)

local DOLLAR_PASSWORD = "v9Kp$7NzQ2mR"
-- Long and random enough for a field of JSON or a query.
local DOLLAR_TOKEN = DOLLAR_PASSWORD .. "8aBd"

for _, c in ipairs({
  { "single_quoted", "DB_PASSWORD='" .. DOLLAR_PASSWORD .. "'" },
  { "url", "postgres://app:" .. DOLLAR_PASSWORD .. "@db/main" },
  { "json", '{"password":"' .. DOLLAR_TOKEN .. '"}' },
  { "url_query", "https://host.example/path?token=" .. DOLLAR_TOKEN .. "&page=2" },
}) do
  case("a_value_with_a_dollar_is_a_secret_too_" .. c[1], function()
    local shown, secrets = hidden(c[2])
    eq(shown:find(DOLLAR_PASSWORD, 1, true), nil, shown)
    eq(secrets:reveal(shown), c[2])
    local command, reason = secrets:reveal("echo " .. shown, true)
    eq(command, nil)
    has(reason, "a shell would interpret")
  end)
end

case("a_value_with_a_dollar_is_a_secret_too_environment", function()
  local secrets = redactor.new(KEY)
  secrets:learn_environment({ DB_PASSWORD = DOLLAR_PASSWORD }, {})
  local shown = secrets:hide("pw " .. DOLLAR_PASSWORD)
  eq(shown:find(DOLLAR_PASSWORD, 1, true), nil, shown)
  eq(secrets:reveal(shown), "pw " .. DOLLAR_PASSWORD)
  eq(secrets:reveal(shown, true), nil)
end)

-- The password with the dollar in the middle, then with each character that
-- ends a value that has no quotes.
local PASSWORDS = { DOLLAR_PASSWORD }
for special in ("$,;(){}[]<>\\"):gmatch(".") do
  PASSWORDS[#PASSWORDS + 1] = "v9Kp" .. special .. "7NzQ2mR8aBd"
end

for _, password in ipairs(PASSWORDS) do
  for _, c in ipairs({
    { "double_quoted", 'DB_PASSWORD="', '"' },
    { "single_quoted", "DB_PASSWORD='", "'" },
    -- Long enough for a field of JSON.
    { "json", '{"password":"', '-tail99"}', '"}' },
  }) do
    case("no_part_of_a_password_is_left_" .. c[1] .. " " .. password, function()
      local text = c[2] .. password .. c[3]
      local shown, secrets = hidden(text)
      eq((shown:gsub("__secret_[%w_]-__", "")), c[2] .. (c[4] or c[3]), shown)
      eq(secrets:reveal(shown), text)
    end)
  end
end

case("no_part_of_a_password_is_left_plain", function()
  local shown = hidden("DB_PASSWORD=" .. DOLLAR_PASSWORD)
  eq((shown:gsub("__secret_[%w_]-__", "")), "DB_PASSWORD=", shown)
end)

case("a_reference_begins_with_a_dollar_or_expands", function()
  for _, text in ipairs({ 'TOKEN="$GITHUB_TOKEN_2"', "API_KEY=abcd1234${VAULT_KEY}", 'API_KEY="abcd1234$(pass x)"' }) do
    eq((hidden(text)), text)
  end
end)

case("a_name_can_hold_a_dash", function()
  local text = "x-api-key: " .. SECRET
  local shown = hidden(text)
  eq(shown:find(SECRET, 1, true), nil, shown)
end)

case("a_value_that_begins_with_a_slash_is_no_path_by_that_alone", function()
  local secret = "/aB3dEfGh4iJkLmN5oPqRsT6uVwXyZ7+ab8cD9eF0"
  local shown = hidden("AWS_SECRET_ACCESS_KEY=" .. secret)
  eq(shown:find(secret, 1, true), nil, shown)
end)

case("a_query_value_ends_at_the_next_parameter", function()
  local url = "https://host.example/path?token=" .. SECRET .. "&page=2#top"
  local shown, secrets = hidden(url)
  eq(shown:sub(-#"&page=2#top"), "&page=2#top", shown)
  eq(secrets:hide("echo " .. SECRET):find(SECRET, 1, true), nil)
  eq(secrets:reveal("curl '" .. shown .. "'", true), "curl '" .. url .. "'")
end)

case("a_short_value_breaks_no_placeholder", function()
  local secrets = redactor.new(KEY)
  secrets:learn("API_KEY", SECRET)
  -- A digit of the hash of the other placeholder, as a build number can be.
  local short = secrets:hide(SECRET):sub(-3, -3)
  secrets:learn("BUILD_ID", short)
  local text = "line " .. short .. ": API_KEY=" .. SECRET .. " build " .. short
  local shown = secrets:hide(text)
  eq(shown:find(SECRET, 1, true), nil, shown)
  eq(secrets:reveal(shown), text, "write")
  eq(secrets:reveal(shown, true), text, "bash")
end)

case("a_short_listed_value_is_no_secret", function()
  local secrets = redactor.new(KEY)
  secrets:learn_environment({ BUILD_ID = "1" }, { BUILD_ID = true })
  eq(#secrets.learned, 0)
end)

case("the_environment_is_known_from_the_start", function()
  local secrets = redactor.new(KEY)
  secrets:learn_environment({
    OPENAI_API_KEY = SECRET,
    KEYBOARD_LAYOUT = "layout-1234",
    BUILD_ID = "listed by the user",
    EDITOR = "nvim",
  }, { BUILD_ID = true })
  eq(#secrets.learned, 2)
  eq(secrets:hide(SECRET .. " listed by the user"):find("[^%w_ ]"), nil)
end)

case("a_long_line_takes_no_long_time", function()
  local started = os.clock()
  hidden(string.rep("a", 2000000) .. string.rep("key ", 100000))
  assert(os.clock() - started < 5, "took " .. (os.clock() - started) .. "s")
end)
