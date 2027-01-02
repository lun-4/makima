local helpers = require("skill_helpers")
local parse_frontmatter = helpers.parse_frontmatter
local build_skill_list = helpers.build_skill_list
local parse_bool = helpers.parse_bool

local failures = {}

local function case(name, fn)
  local ok, err = pcall(fn)
  if not ok then
    table.insert(failures, name .. ": " .. tostring(err))
  end
end

local function eq(actual, expected, msg)
  if actual ~= expected then
    error((msg or "") .. "\nexpected: " .. tostring(expected) .. "\n  actual: " .. tostring(actual))
  end
end

-- ── parse_frontmatter ──

case("frontmatter_with_name_and_description", function()
  local fm, body =
    parse_frontmatter("---\nname: git-release\ndescription: Create releases\n---\n## Instructions\nDo stuff")
  eq(fm.name, "git-release")
  eq(fm.description, "Create releases")
  assert(body:find("Instructions"), "body should contain content after closing ---")
end)

case("no_frontmatter_returns_content_as_body", function()
  local fm, body = parse_frontmatter("Just content without frontmatter")
  eq(fm.name, nil)
  eq(body, "Just content without frontmatter")
end)

case("frontmatter_with_leading_whitespace", function()
  local fm, body = parse_frontmatter("  \n---\nname: trimmed\n---\nBody here")
  eq(fm.name, "trimmed")
  eq(body, "Body here")
end)

case("frontmatter_no_closing_delimiter", function()
  local input = "---\nname: oops\nThis never closes"
  local fm, body = parse_frontmatter(input)
  eq(fm.name, nil)
  eq(body, input)
end)

case("frontmatter_invalid_yaml_falls_back", function()
  local fm, body = parse_frontmatter("---\n: invalid: yaml: [[\n---\nBody")
  eq(fm.name, nil)
  eq(body, "Body")
end)

case("frontmatter_empty_body_after_close", function()
  local fm, body = parse_frontmatter("---\nname: x\n---\n   ")
  eq(fm.name, "x")
  eq(body, "")
end)

case("frontmatter_body_with_embedded_triple_dashes", function()
  local fm, body = parse_frontmatter("---\nname: tricky\n---\nSome text\n---\nMore text")
  eq(fm.name, "tricky")
  assert(body:find("Some text"), "body should start after first closing ---")
end)

case("frontmatter_only_dashes_no_yaml", function()
  local fm, body = parse_frontmatter("---\n\n---\nBody")
  eq(body, "Body")
end)

-- ── parse_bool ──

case("parse_bool_spellings", function()
  for _, value in ipairs({ true, 1, "true", "TRUE", "yes", "YES", "on", "On", "1" }) do
    eq(parse_bool(value), true, "expected truthy: " .. tostring(value))
  end
  for _, value in ipairs({ false, 0, "false", "no", "off", "0", "" }) do
    eq(parse_bool(value), false, "expected falsey: " .. tostring(value))
  end
  eq(parse_bool(nil), false, "expected nil to be false")
end)

-- ── skill_fields ──

local FOLDER = "from-folder"

case("skill_fields_name_comes_from_the_folder_when_left_out", function()
  local fm = parse_frontmatter("---\ndescription: Does it\n---\nBody")
  local fields = helpers.skill_fields(fm, FOLDER)
  eq(fields.name, FOLDER)
  eq(fields.description, "Does it")
end)

for label, frontmatter in pairs({
  empty_description = { "name: x\ndescription: \n", "description" },
  blank_description = { "name: x\ndescription: '  '\n", "description" },
  list_description = { "name: x\ndescription: [a, b]\n", "description" },
  number_description = { "name: x\ndescription: 3\n", "description" },
  missing_description = { "name: x\n", "description" },
  empty_name = { "name: \ndescription: d\n", "name" },
  list_name = { "name: [a]\ndescription: d\n", "name" },
  number_name = { "name: 3\ndescription: d\n", "name" },
}) do
  case("skill_fields_rejects_" .. label, function()
    local fm = parse_frontmatter("---\n" .. frontmatter[1] .. "---\nBody")
    local fields, fault = helpers.skill_fields(fm, FOLDER)
    eq(fields, nil)
    eq(fault, frontmatter[2])
  end)
end

case("skill_fields_rejects_a_file_without_frontmatter", function()
  local fm = parse_frontmatter("Just content")
  local fields, fault = helpers.skill_fields(fm, FOLDER)
  eq(fields, nil)
  eq(fault, "description")
end)

-- ── build_skill_list ──

case("build_skill_list_empty", function()
  local result = build_skill_list({})
  assert(result:find("No skills available"), "empty list should say no skills available")
  assert(result:find("<available_skills>"), "should have opening tag")
  assert(result:find("</available_skills>"), "should have closing tag")
end)

case("build_skill_list_single_skill", function()
  local skills = {
    test = { name = "test-skill", description = "A test skill" },
  }
  local result = build_skill_list(skills)
  assert(result:find("test%-skill"), "should contain skill name")
  assert(result:find("A test skill"), "should contain description")
  assert(not result:find("No skills available"), "should not say no skills")
end)

case("build_skill_list_skips_model_disabled_skill", function()
  local skills = {
    visible = { name = "visible", description = "Visible skill" },
    hidden = { name = "hidden", description = "Hidden skill", disable_model_invocation = true },
  }
  local result = build_skill_list(skills)
  assert(result:find("visible", 1, true), "should contain the visible skill")
  assert(result:find("Visible skill", 1, true), "should contain the visible description")
  assert(not result:find("hidden", 1, true), "should not contain the hidden skill")
end)

case("build_skill_list_only_model_disabled_skills", function()
  local skills = {
    hidden = { name = "hidden", description = "Hidden skill", disable_model_invocation = true },
  }
  local result = build_skill_list(skills)
  assert(result:find("No skills available", 1, true), "should say no skills are available")
  assert(not result:find("hidden", 1, true), "should not contain the hidden skill")
end)

case("build_skill_list_sorted_alphabetically", function()
  local skills = {
    z = { name = "zebra", description = "Z skill" },
    a = { name = "alpha", description = "A skill" },
    m = { name = "middle", description = "M skill" },
  }
  local result = build_skill_list(skills)
  local alpha_pos = result:find("alpha")
  local middle_pos = result:find("middle")
  local zebra_pos = result:find("zebra")
  assert(alpha_pos < middle_pos, "alpha should come before middle")
  assert(middle_pos < zebra_pos, "middle should come before zebra")
end)

-- ── builtin plugin_dev skill ──

case("builtin_index_line_numbers_match_reference", function()
  local builtin = require("plugin_dev")
  local ref = require("plugin_dev_reference")
  local lines = makima.split(ref.content, "\n")
  local checked = 0
  for ln, sig in builtin.content:gmatch("\n%- L(%d+) `([^`]+)`") do
    local target = lines[tonumber(ln)]
    local heading = "### `" .. sig .. "`"
    assert(
      target and target:find(heading, 1, true) == 1,
      "index L" .. ln .. " should point at " .. heading .. ", got: " .. tostring(target)
    )
    checked = checked + 1
  end
  assert(checked > 100, "expected the index to cover the reference, checked " .. checked)
  assert(
    builtin.content:find(builtin.reference_placeholder, 1, true),
    "content should contain the reference path placeholder"
  )
end)

-- ── builtin init skill ──

case("builtin_init_skill_is_model_hidden", function()
  local skill = require("init_skill")
  local result = build_skill_list({ [skill.name] = skill })
  assert(result:find("No skills available", 1, true), "hidden builtin should leave the list empty")
  assert(not result:find("init", 1, true), "hidden builtin should not be listed")
end)

-- ── builtin skill-creator skill ──

case("builtin_skill_creator_is_model_visible", function()
  local skill = require("skill_creator")
  local result = build_skill_list({ [skill.name] = skill })
  assert(result:find("skill-creator", 1, true), "visible builtin should be listed")
  assert(result:find("Create, update, or review makima skills", 1, true), "description should be listed")
end)

-- ── the view ──

local th = require("makima.test_helpers")
local SKILL_BODY = "**Steps**"

local skill_tool
do
  local register_tool = makima.api.register_tool
  makima.api.register_tool = function(spec)
    skill_tool = spec
  end
  load_plugin()
  makima.api.register_tool = register_tool
end

-- How often {fn} draws Markdown, with its tasks run at once.
local function markdown_draws(fn)
  local original = { buf = makima.ui.buf, markdown = makima.ui.markdown, run = makima.async.run }
  local calls = 0
  makima.ui.buf = function()
    return { set_lines = function() end, on = function() end, line = function() end }
  end
  makima.ui.markdown = function()
    calls = calls + 1
    return {}
  end
  makima.async.run = function(task)
    task()
  end
  local ok, err = pcall(fn)
  makima.ui.buf, makima.ui.markdown, makima.async.run = original.buf, original.markdown, original.run
  assert(ok, tostring(err))
  return calls
end

local function view_ctx(cwd, state)
  return {
    resolve_path = function()
      return cwd
    end,
    state = function()
      return state
    end,
    tool_output_lines = function()
      return {}
    end,
  }
end

case("handler_draws_the_skill_as_markdown", function()
  local dir = th.mktmpdir("skill_view")
  local ok, err = pcall(function()
    local skill_dir = makima.fs.joinpath(dir, ".makima", "skills", "demo")
    makima.fs.mkdir(skill_dir, { parents = true })
    makima.fs.write(
      makima.fs.joinpath(skill_dir, "SKILL.md"),
      "---\nname: demo\ndescription: A demo\n---\n" .. SKILL_BODY
    )
    local result
    local calls = markdown_draws(function()
      result = skill_tool.handler({ name = "demo" }, view_ctx(dir))
    end)
    eq(result.is_error, nil, result.llm_output)
    eq(calls, 1)
  end)
  th.rmtree(dir)
  assert(ok, tostring(err))
end)

for _, c in ipairs({ { "SKILL.md", 1 }, { "skill.lua", 0 } }) do
  local file, want = c[1], c[2]
  case("restore_draws_" .. file, function()
    local state = { content = SKILL_BODY, location = "/skills/demo/" .. file }
    local calls = markdown_draws(function()
      skill_tool.restore({ name = "demo" }, "", false, view_ctx("/", state))
    end)
    eq(calls, want)
  end)
end

if #failures > 0 then
  error(#failures .. " case(s) failed:\n\n" .. table.concat(failures, "\n\n"))
end
