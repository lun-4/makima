local SKILL_FILE = "SKILL.md"
local NOT_FOUND = "skill not found: "
local REFERENCE_FILE = "lua-api.md"
local REFERENCE_UNAVAILABLE = "(unavailable; full reference inlined below)"
local shorten_path = require("makima.shorten_path")
local ToolView = require("makima.tool_view")
local ReferenceChip = require("makima.reference_chip")
local helpers = require("skill_helpers")
local parse_frontmatter = helpers.parse_frontmatter
local build_skill_list = helpers.build_skill_list
local parse_bool = helpers.parse_bool
local skill_fields = helpers.skill_fields

local MAKIMA_SKILL_DIR = ".makima/skills"
local SHARED_SKILL_DIR = ".agents/skills"
local PROJECT_SKILL_DIRS = { MAKIMA_SKILL_DIR, SHARED_SKILL_DIR }
local GLOBAL_SKILL_DIRS = { SHARED_SKILL_DIR }
local SKIPPED = "skipped the skill %s: its %s must be a non-empty string"

-- Where skills are looked for, under the home directory and under each folder
-- of the project, lowest precedence first. These are makima's own; another
-- plugin adds folders by wrapping this slot, as inherit does for the skills of
-- other coding agents. Makima's own win over every folder added, wherever it
-- is in the list.
local skill_dirs = makima.api.declare_slot("skill.dirs", function()
  return { global = table.clone(GLOBAL_SKILL_DIRS), project = table.clone(PROJECT_SKILL_DIRS) }
end)

local function is_own(own_dirs, rel)
  return table.find(own_dirs, rel) ~= nil
end

-- Each broken skill is told once, though every lookup scans again.
local reported = {}

local function report_skipped(path, field)
  local notice = string.format(SKIPPED, path, field)
  if not reported[notice] then
    reported[notice] = true
    makima.log.warn(notice)
    makima.notify(notice)
  end
end

local function scan_skill_dir(dir, skills)
  local entries = makima.fs.dir(dir)
  if not entries then
    return
  end
  for _, entry in ipairs(entries) do
    if entry[2] == "directory" then
      local skill_path = makima.fs.joinpath(dir, entry[1], SKILL_FILE)
      local content = makima.fs.read(skill_path)
      if content then
        local fm, body = parse_frontmatter(content)
        local fields, fault = skill_fields(fm, entry[1])
        if not fields then
          report_skipped(skill_path, fault)
        elseif #body > 0 then
          skills[fields.name] = {
            name = fields.name,
            description = fields.description,
            content = body,
            location = skill_path,
            disable_model_invocation = parse_bool(fm["disable-model-invocation"]),
          }
        end
      end
    end
  end
end

local function find_project_ancestors(cwd)
  -- Callers without a tool ctx (the completion source, the expander) have no
  -- session cwd to pass, so they fall back to the process cwd.
  cwd = cwd or makima.uv.cwd()
  if not cwd then
    return {}
  end
  local dirs = { cwd }
  if makima.fs.metadata(makima.fs.joinpath(cwd, ".git")) then
    return dirs
  end
  for _, parent in ipairs(makima.fs.parents(cwd)) do
    dirs[#dirs + 1] = parent
    if makima.fs.metadata(makima.fs.joinpath(parent, ".git")) then
      break
    end
  end
  return dirs
end

local opts = makima.api.register_options({
  plugin_dev = { default = true, desc = "Offer the builtin makima-plugin-dev skill for writing makima plugins." },
  skill_creator = { default = true, desc = "Offer the builtin skill-creator skill for writing and testing skills." },
})

local plugin_dev = require("plugin_dev")
local plugin_dev_reference = require("plugin_dev_reference")
local init_skill = require("init_skill")
local skill_creator = require("skill_creator")

local function resolve_builtin_content()
  local state = makima.env.state_dir()
  if state then
    local dir = makima.fs.joinpath(state, "docs")
    local path = makima.fs.joinpath(dir, REFERENCE_FILE)
    local _, err = makima.fs.mkdir(dir, { parents = true })
    if not err then
      _, err = makima.fs.atomic_write(path, plugin_dev_reference.content)
    end
    if not err then
      return (plugin_dev.content:gsub(plugin_dev.reference_placeholder, function()
        return path
      end))
    end
    makima.log.warn("failed to write lua api reference to " .. path .. ": " .. tostring(err))
  end
  local content = plugin_dev.content:gsub(plugin_dev.reference_placeholder, REFERENCE_UNAVAILABLE)
  return content .. "\n---\n\n" .. plugin_dev_reference.content
end

local function add_builtin_skill(skills, module, resolve)
  skills[module.name] = {
    name = module.name,
    description = module.description,
    content = module.content,
    location = "builtin:" .. module.name,
    disable_model_invocation = module.disable_model_invocation,
    resolve = resolve,
  }
end

local function discover_skills(cwd)
  local skills = {}

  if opts.plugin_dev then
    add_builtin_skill(skills, plugin_dev, resolve_builtin_content)
  end
  add_builtin_skill(skills, init_skill)
  if opts.skill_creator then
    add_builtin_skill(skills, skill_creator)
  end

  local dirs = skill_dirs()
  local home = makima.uv.os_homedir()
  local config = makima.env.config_dir()
  local no_project = makima.env.no_project()
  local ancestors = find_project_ancestors(cwd)
  -- The added folders first and makima's own after them, so the last found,
  -- which wins, is makima's own.
  for _, own in ipairs({ false, true }) do
    if own and config then
      scan_skill_dir(makima.fs.joinpath(config, "skills"), skills)
    end
    if home then
      for _, rel in ipairs(dirs.global) do
        if is_own(GLOBAL_SKILL_DIRS, rel) == own then
          scan_skill_dir(makima.fs.joinpath(home, rel), skills)
        end
      end
    end
    for _, ancestor in ipairs(ancestors) do
      for _, rel in ipairs(dirs.project) do
        if is_own(PROJECT_SKILL_DIRS, rel) == own and not (no_project and rel == MAKIMA_SKILL_DIR) then
          scan_skill_dir(makima.fs.joinpath(ancestor, rel), skills)
        end
      end
    end
  end

  return skills
end

local boot_skills = discover_skills(makima.uv.cwd())
local description = "Load a skill that provides instructions and workflows for specific tasks."
  .. " When the user message names a skill, load it with this tool, even if it is not in the list below."
  .. build_skill_list(boot_skills)

local function format_skill(content, location)
  local lines = {}
  for i, line in ipairs(makima.split(content, "\n")) do
    lines[#lines + 1] = string.format("%4d | %s", i, line)
  end
  return location .. "\n" .. table.concat(lines, "\n")
end

-- One body builder for the handler and restore, so both render alike.
local function build_skill_view(content, location, ctx)
  local buf = makima.ui.buf()
  local view = ToolView.new(buf, ToolView.tool_opts(ctx, "other"))

  if not view:set_document(content, location) then
    for line in format_skill(content, location):gmatch("([^\n]*)\n?") do
      view:append(line)
    end
  end
  view:finish()
  return buf
end

makima.api.register_tool({
  name = "skill",
  kind = "read",
  description = description,

  schema = {
    type = "object",
    properties = {
      name = { type = "string", description = "Name of the skill to load", required = true },
    },
  },

  header = function(input)
    return input.name
  end,

  restore = function(_input, output, _is_error, ctx)
    local st = ctx:state()
    if st and type(st.content) == "string" and type(st.location) == "string" then
      return build_skill_view(st.content, st.location, ctx)
    end
    return ToolView.restore(output, ToolView.tool_opts(ctx, "other"))
  end,

  handler = function(input, ctx)
    if not input.name then
      return { llm_output = "error: name is required", is_error = true }
    end

    local cwd, cwd_err = ctx:resolve_path(".")
    if not cwd then
      return { llm_output = "error: " .. tostring(cwd_err), is_error = true }
    end
    local skills = discover_skills(cwd)
    local skill = skills[input.name]
    if not skill then
      local available = build_skill_list(skills)
      return { llm_output = NOT_FOUND .. input.name .. available, is_error = true }
    end
    if skill.resolve then
      skill.content = skill.resolve()
    end

    local formatted = format_skill(skill.content, skill.location)

    local short = shorten_path(skill.location)
    local header_buf = makima.ui.buf()
    header_buf:line({ { short, "path" } })

    return {
      llm_output = formatted,
      body = build_skill_view(skill.content, skill.location, ctx),
      header = header_buf,
      -- What the view was built from, so restore renders the same view.
      state = { content = skill.content, location = skill.location },
    }
  end,
})

-- A skill loads for the next turn, so it means nothing in an answer to a question.
local SURFACES = { "prompt" }

makima.api.register_completion_source("skill", {
  surfaces = SURFACES,
  get_items = function(_ctx)
    local skills = discover_skills()
    local items = {}
    for name, skill in pairs(skills) do
      items[#items + 1] = {
        label = "skill:" .. name,
        kind = "skill",
        insertion = "@skill:" .. name,
        description = skill.description or "",
      }
    end
    return items
  end,
})

local function expand_skill(ref)
  local value = ref.value
  local skills = discover_skills()
  if skills[value] then
    return "<skill:" .. value .. ">", nil
  end
  return nil, "unknown skill: " .. value
end

makima.api.register_expander("skill", expand_skill, { surfaces = SURFACES })
makima.api.register_expander("s", expand_skill, { surfaces = SURFACES })
makima.api.register_reference_renderer("skill", ReferenceChip.renderer("skill"))

-- `after_instructions` is a system-only slot, so this teaches the main agent
-- what the token means without costing subagent prompts any tokens.
makima.api.register_prompt_hint({
  slot = "after_instructions",
  content = "A `<skill:name>` token in a user message (typed as `@skill:name`) requests that skill: load it with the skill tool before answering.",
})
