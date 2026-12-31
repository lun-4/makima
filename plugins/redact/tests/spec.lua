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

case("the_environment_is_known_from_the_start", function()
  local secrets = redactor.new(KEY)
  secrets:learn_environment({
    OPENAI_API_KEY = SECRET,
    KEYBOARD_LAYOUT = "layout-1234",
    BUILD_ID = "listed by the user",
    EDITOR = "nvim",
  }, { BUILD_ID = true })
  eq(#secrets.ordered, 2)
  eq(secrets:hide(SECRET .. " listed by the user"):find("[^%w_ ]"), nil)
end)

case("a_long_line_takes_no_long_time", function()
  local started = os.clock()
  hidden(string.rep("a", 2000000) .. string.rep("key ", 100000))
  assert(os.clock() - started < 5, "took " .. (os.clock() - started) .. "s")
end)
