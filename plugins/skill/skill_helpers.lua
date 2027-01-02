local trim = require("makima.lines").trim

local TRUTHY = { ["true"] = true, ["yes"] = true, ["on"] = true, ["1"] = true }

local M = {}

function M.parse_frontmatter(content)
  local rest = content:match("^%s*%-%-%-\n(.*)")
  if not rest then
    return {}, content
  end
  local end_pos = rest:find("\n%-%-%-")
  if not end_pos then
    return {}, content
  end
  local yaml_str = rest:sub(1, end_pos)
  local body = trim(rest:sub(end_pos + 4))
  local fm, _ = makima.yaml.decode(yaml_str)
  if type(fm) ~= "table" then
    fm = {}
  end
  return fm, body
end

local function text(value)
  return type(value) == "string" and trim(value) ~= ""
end

-- `{ name, description }` of a skill, from its frontmatter {fm} and the
-- folder {folder} it is in, which names it when the frontmatter does not.
-- Nil and the field that is not a non-empty string otherwise: every skill
-- stands in one list, and one that cannot be listed must not break it.
function M.skill_fields(fm, folder)
  local name = fm.name
  if name == nil then
    name = folder
  end
  if not text(name) then
    return nil, "name"
  end
  if not text(fm.description) then
    return nil, "description"
  end
  return { name = name, description = fm.description }
end

function M.parse_bool(value)
  if value == true or value == 1 then
    return true
  end
  return type(value) == "string" and TRUTHY[value:lower()] == true
end

function M.build_skill_list(skills)
  local sorted = {}
  for _, s in pairs(skills) do
    if s.disable_model_invocation ~= true then
      sorted[#sorted + 1] = s
    end
  end
  table.sort(sorted, function(a, b)
    return a.name < b.name
  end)

  if #sorted == 0 then
    return "\n\n<available_skills>\nNo skills available.\n</available_skills>"
  end

  local lines = {}
  for _, s in ipairs(sorted) do
    lines[#lines + 1] = "- " .. s.name .. ": " .. s.description
  end
  return "\n\n<available_skills>\n" .. table.concat(lines, "\n") .. "\n</available_skills>"
end

return M
