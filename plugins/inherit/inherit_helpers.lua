-- Shared discovery for the inherit plugin: where each other harness keeps
-- rules, skills, MCP servers, memories and conversations on disk, and how to
-- parse the formats that are not plain markdown or JSON.
--
-- Every function is read-only and returns plain tables.

local trim = require("makima.lines").trim

local M = {}

-- The largest transcript we are willing to read into Lua memory (see the
-- plugin's memory cap). Listing never reads bodies, so this only gates import.
M.MAX_TRANSCRIPT_BYTES = 24 * 1024 * 1024
-- Where imported rules go: makima's global instructions, and a project's own
-- that makima reads beside its AGENTS.md.
M.RULE_FILE = "AGENTS.md"
M.LOCAL_RULE_FILE = "AGENTS.local.md"
M.MCP_FILE = "mcp.toml"
M.SKILL_FILE = "SKILL.md"
M.ALREADY_EXISTS = "already exists"
-- The longest name Agent Skills allows.
local MAX_SKILL_NAME = 64
-- How much of a skill folder `/inherit` copies. A larger one is refused whole:
-- a skill missing some of its files points its model at nothing.
local MAX_SKILL_FILES = 200
local MAX_SKILL_BYTES = 8 * 1024 * 1024
local MAX_SKILL_DEPTH = 8
-- The skill folders of other agents, which makima reads only through the
-- `skills` kind: under the home directory, and under each folder of the
-- project. Claude Code's commands folder, which Rust reads, goes with them.
M.SKILL_DIRS = {
  global = {
    ".claude/skills",
    ".config/opencode/skills",
    ".omp/agent/skills",
    ".codex/skills",
    ".copilot/skills",
  },
  project = {
    ".claude/skills",
    ".opencode/skills",
    ".github/skills",
    ".codex/skills",
    ".cursor/skills",
  },
}

local function home()
  return makima.uv.os_homedir()
end

local function env(name)
  local ok, value = pcall(makima.uv.os_getenv, name)
  return ok and value or nil
end

local function exists(path)
  local ok = path and makima.fs.metadata(path)
  return ok ~= nil
end

local function is_dir(path)
  local meta = path and makima.fs.metadata(path)
  return meta ~= nil and meta.is_dir == true
end

local function is_file(path)
  local meta = path and makima.fs.metadata(path)
  return meta ~= nil and meta.is_file == true
end

local function join(...)
  return makima.fs.joinpath(...)
end

-- Where VS Code and its forks keep their per-editor directories.
local function editor_config_dir()
  local appdata = env("APPDATA")
  if appdata then
    return appdata
  end
  local h = home()
  if not h then
    return nil
  end
  local mac = join(h, "Library", "Application Support")
  return is_dir(mac) and mac or join(h, ".config")
end

local function read(path)
  if not is_file(path) then
    return nil
  end
  return makima.fs.read(path)
end

local function read_json(path)
  local text = read(path)
  if not text then
    return nil
  end
  local ok, value = pcall(makima.json.decode, text)
  return ok and value or nil
end

local function sorted_entries(path, kind)
  local entries = makima.fs.dir(path)
  if not entries then
    return {}
  end
  local out = {}
  for _, entry in ipairs(entries) do
    if entry[2] == kind then
      out[#out + 1] = entry[1]
    end
  end
  table.sort(out)
  return out
end

-- Walks up from `dir` to the first ancestor that looks like a project root.
-- Each harness documents a slightly different stop rule; they all agree that
-- `.git` ends the search, and that a missing `.git` still means "this dir".
local function ancestors(dir)
  local out = {}
  local current = dir
  while current do
    out[#out + 1] = current
    if exists(join(current, ".git")) then
      break
    end
    local parent = makima.fs.dirname(current)
    if not parent or parent == current then
      break
    end
    current = parent
  end
  return out
end

-- Splits leading `---` frontmatter off a markdown file. Returns the raw
-- frontmatter text and the body. A file without frontmatter returns an empty
-- frontmatter string (never nil, so callers can tell "none" from "failed" and
-- the body stays the first return value of the tuple).
function M.split_frontmatter(text)
  local open_end = text:match("^%-%-%-\r?\n()")
  if not open_end then
    return "", text
  end
  -- The closing delimiter is `---` on its own line. `closing` lands on the
  -- newline that ends the last frontmatter line; the body starts after the
  -- closing line's own newline.
  local closing = text:find("\n%-%-%-[ \t]*\r?\n", open_end)
  if not closing then
    return "", text
  end
  local newline = text:find("\r?\n", closing + 4)
  if not newline then
    return "", text
  end
  local frontmatter = text:sub(open_end, closing - 1)
  local body = text:sub(newline + 1)
  return frontmatter, (body:gsub("^\r?\n", ""))
end

local function unquote(value)
  return (value:gsub("^[\"']", ""):gsub("[\"']$", ""))
end

-- Agent Skills frontmatter (`name:` / `description:`), used by every harness
-- that ships a `skills/<name>/SKILL.md` tree.
local function parse_skill(path)
  local text = read(path)
  if not text then
    return nil
  end
  local frontmatter = "\n" .. M.split_frontmatter(text)
  local name = frontmatter:match("\nname:%s*([^\r\n]*)")
  local description = frontmatter:match("\ndescription:%s*([^\r\n]*)") or ""
  return {
    name = unquote(name or makima.fs.basename(makima.fs.dirname(path)) or "skill"),
    description = unquote(trim(description)),
    text = text,
    has_frontmatter = frontmatter ~= "\n",
    location = path,
  }
end

-- Collects `skills/<name>/SKILL.md` under `root`, first path wins on a name
-- clash, matching how makima's own skill tool resolves duplicates.
local function scan_skills(root, into, seen)
  for _, dirname in ipairs(sorted_entries(root, "directory")) do
    local path = join(root, dirname, M.SKILL_FILE)
    if is_file(path) then
      local skill = parse_skill(path)
      if skill and not seen[skill.name] then
        seen[skill.name] = true
        into[#into + 1] = skill
      end
    end
  end
end

-- {path}, a file of makima's own below {base}, when nothing on the way from
-- {base} to it is a link. A link there, which a repository can ship, would
-- lead a write into a file of somebody else's. Nil and the reason otherwise.
function M.own_path(base, path)
  if path:sub(1, #base) ~= base then
    return nil, path .. " is not in " .. base
  end
  local current = base
  for part in path:sub(#base + 1):gmatch("[^/\\]+") do
    current = join(current, part)
    local meta, err = makima.fs.metadata(current)
    if err then
      return nil, "cannot check " .. current .. ": " .. tostring(err)
    elseif meta and meta.is_symlink then
      return nil, current .. " is a link"
    end
  end
  return current
end

-- The text of {path}, a file of makima's own below {base}, or "" when there is
-- none yet. Nil and an error when it is there and cannot be read: writing
-- then would put the import in place of what the user has.
function M.read_own(base, path)
  local own, link_err = M.own_path(base, path)
  if not own then
    return nil, link_err
  end
  local text, err = makima.fs.read(own)
  if text then
    return text
  end
  local meta, stat_err = makima.fs.metadata(own)
  if not meta and not stat_err then
    return ""
  end
  return nil, "cannot read " .. own .. ": " .. tostring(err or stat_err)
end

-- Writes {content} to {path}, a file of makima's own below {base}, and the
-- folders on the way. {opts} goes to `makima.fs.atomic_write`.
function M.write_own(base, path, content, opts)
  local own, link_err = M.own_path(base, path)
  if not own then
    return nil, link_err
  end
  local ok, err = makima.fs.mkdir(makima.fs.dirname(own), { parents = true })
  if ok then
    ok, err = makima.fs.atomic_write(own, content, opts)
  end
  if not ok then
    return nil, "write error: " .. tostring(err)
  end
  return true
end

-- Where `/inherit` copies a skill: `<cwd>/.makima/skills/<name>`. The name
-- comes from a file someone else wrote, so it must be one plain folder name.
-- Nil and the reason otherwise.
function M.skill_target(cwd, name)
  if type(name) ~= "string" or #name > MAX_SKILL_NAME or not name:match("^[%w][%w._%-]*$") then
    return nil, "not a plain folder name: " .. tostring(name)
  end
  return M.own_path(cwd, join(cwd, ".makima", "skills", name))
end

-- The files of the skill folder {dir}, relative to it, when it can be copied
-- whole: nothing in it is a link, and it is not too large. Nil and the
-- reason otherwise.
function M.skill_files(dir)
  local entries, err = makima.fs.dir(dir, { depth = MAX_SKILL_DEPTH })
  if not entries then
    return nil, "cannot list " .. dir .. ": " .. tostring(err)
  end
  local files, bytes = {}, 0
  for _, entry in ipairs(entries) do
    local rel, kind = entry[1], entry[2]
    local meta = makima.fs.metadata(join(dir, rel))
    local depth = select(2, rel:gsub("[/\\]", "")) + 1
    if kind == "link" or (meta and meta.is_symlink) then
      return nil, rel .. " in " .. dir .. " is a link"
    elseif not meta or (kind ~= "file" and kind ~= "directory") then
      return nil, rel .. " in " .. dir .. " is neither a file nor a folder"
    elseif kind == "directory" and depth >= MAX_SKILL_DEPTH then
      return nil, dir .. " has folders more than " .. MAX_SKILL_DEPTH .. " deep"
    elseif kind == "file" then
      files[#files + 1] = rel
      bytes += meta.size
    end
  end
  if #files > MAX_SKILL_FILES or bytes > MAX_SKILL_BYTES then
    return nil, dir .. " has more than " .. MAX_SKILL_FILES .. " files or " .. (MAX_SKILL_BYTES / 1048576) .. " MB"
  end
  table.sort(files)
  return files
end

-- The frontmatter that a skill without one gets when it is copied. The skill
-- plugin takes only a skill with a description, and the first line of its
-- text is the nearest it has to one.
local function frontmatter_for(name, text)
  local first = text:match("[^\r\n]*%S[^\r\n]*") or ""
  local description = trim((first:gsub("^%s*#+", "")))
  if description == "" then
    description = name
  end
  return "---\nname: " .. name .. "\ndescription: " .. makima.json.encode(description) .. "\n---\n"
end

-- Copies the folder of {skill} to `<cwd>/.makima/skills/<name>/`, a tree
-- makima's own skill tool already scans. The folder is copied whole, as its
-- `SKILL.md` may point at scripts and notes beside it, and each file as it
-- is, so its frontmatter (a description, whether the model may call it) says
-- the same here and a script still runs.
function M.copy_skill(skill, cwd)
  local target, target_err = M.skill_target(cwd, skill.name)
  if not target then
    return nil, target_err
  end
  if makima.fs.metadata(target) then
    return nil, M.ALREADY_EXISTS
  end
  local source = makima.fs.dirname(skill.location)
  local files, files_err = M.skill_files(source)
  if not files then
    return nil, files_err
  end
  for _, rel in ipairs(files) do
    local content, err, meta
    if rel == M.SKILL_FILE then
      content = skill.has_frontmatter and skill.text or (frontmatter_for(skill.name, skill.text) .. skill.text)
    else
      local path = join(source, rel)
      content, err = makima.fs.read_bytes(path)
      meta = makima.fs.metadata(path)
    end
    local ok
    if content then
      ok, err = M.write_own(cwd, join(target, rel), content, { executable = meta ~= nil and meta.executable })
    end
    if not ok then
      -- Half a skill would win over the whole one on its name.
      makima.fs.rm(target, { recursive = true, force = true })
      return nil, tostring(err)
    end
  end
  return true
end

-- Where makima reads a project's own files: the root of its checkout, or
-- the folder itself outside one.
function M.project_root(cwd)
  return makima.env.project_root(cwd) or cwd
end

-- `mcp.toml` expands variables in `environment` and `headers` only.
local function needs_expansion(server)
  for _, arg in ipairs(server.command or {}) do
    if arg:find("${", 1, true) then
      return true
    end
  end
  return server.url ~= nil and server.url:find("${", 1, true) ~= nil
end

-- The servers the user's other agents would start here. Those they start
-- everywhere have a `target`, makima's global `mcp.toml`. Those they keep for
-- this project alone have none: the project's own `mcp.toml` is in the
-- repository, and their keys would be one `git add` away from everybody who
-- clones it. The discovery is the one `plugins.inherit.mcp` uses, so nothing
-- a repository ships, nothing of another project and nothing turned off is
-- among them. Values stay as the other agent wrote them, `${VAR}` included.
function M.mcp_servers(cwd)
  local global = makima.env.config_dir()
  local servers = makima.mcp.inheritable(cwd) or {}
  for _, server in ipairs(servers) do
    if global and not server.project then
      server.base = global
      server.target = join(global, M.MCP_FILE)
    end
    server.needs_expansion = needs_expansion(server)
  end
  return servers
end

-- MCP server entries makima itself already declares, so the planner never
-- offers to import something that is already configured.
function M.makima_mcp_names(cwd)
  local names = {}
  local function add_from(path)
    -- One that cannot be read or parsed is refused when the import writes.
    for _, name in ipairs(makima.mcp.declared(read(path) or "") or {}) do
      names[name] = true
    end
  end
  local config = makima.env.config_dir()
  if config then
    add_from(join(config, M.MCP_FILE))
  end
  add_from(join(M.project_root(cwd), ".makima", M.MCP_FILE))
  return names
end

-- The instruction file each harness applies to every project.
function M.global_rules()
  local h = home()
  local config = makima.env.config_dir()
  if not h or not config then
    return {}
  end
  local copilot = env("COPILOT_HOME") or join(h, ".copilot")
  local out = {}
  for _, rule in ipairs({
    { source = "omp", path = join(h, ".omp", "agent", "AGENTS.md"), label = "~/.omp/agent/AGENTS.md" },
    { source = "codex", path = join(h, ".codex", "AGENTS.md"), label = "~/.codex/AGENTS.md" },
    { source = "claude", path = join(h, ".claude", "CLAUDE.md"), label = "~/.claude/CLAUDE.md" },
    { source = "gemini", path = join(h, ".gemini", "GEMINI.md"), label = "~/.gemini/GEMINI.md" },
    {
      source = "copilot",
      path = join(copilot, "copilot-instructions.md"),
      label = "~/.copilot/copilot-instructions.md",
    },
    {
      source = "windsurf",
      path = join(h, ".codeium", "windsurf", "memories", "global_rules.md"),
      label = "global_rules.md",
    },
  }) do
    if is_file(rule.path) then
      rule.base = config
      rule.target = join(config, M.RULE_FILE)
      out[#out + 1] = rule
    end
  end
  return out
end

-- Rules: the project's markdown files that steer the model, one list of paths
-- per source. makima already loads the first of AGENTS.md / CLAUDE.md /
-- .cursorrules / .windsurfrules / .clinerules / GEMINI.md etc. from the project
-- root itself; the caller drops those. They go to the project's own
-- AGENTS.local.md, never to every project: a repository wrote them.
function M.project_rules(cwd)
  local out = {}
  local seen = {}
  local project = M.project_root(cwd)
  local target = join(project, M.LOCAL_RULE_FILE)
  local function add(source, path, label)
    if is_file(path) and not seen[path] then
      seen[path] = true
      out[#out + 1] =
        { source = source, path = path, label = label or makima.fs.basename(path), base = project, target = target }
    end
  end

  -- Files without frontmatter are instruction-grade; makima has no directory
  -- rules mechanism, so they are offered as one aggregate.
  local roots = ancestors(cwd)
  local root_files = {
    { name = ".cursorrules", source = "cursor" },
    { name = ".windsurfrules", source = "windsurf" },
    { name = ".clinerules", source = "cline" },
    { name = "CONVENTIONS.md", source = "shared" },
    { name = "CODING_AGENT.md", source = "shared" },
  }
  for _, root in ipairs(roots) do
    for _, file in ipairs(root_files) do
      local path = join(root, file.name)
      if file.name == ".clinerules" and is_dir(path) then
        for _, md in ipairs(sorted_entries(path, "file")) do
          if md:match("%.md$") then
            add("cline", join(path, md), ".clinerules/" .. md)
          end
        end
      else
        add(file.source, path, file.name)
      end
    end
    for _, md in ipairs(sorted_entries(join(root, ".cursor", "rules"), "file")) do
      if md:match("%.mdc$") or md:match("%.md$") then
        add("cursor", join(root, ".cursor", "rules", md), md)
      end
    end
    for _, md in ipairs(sorted_entries(join(root, ".windsurf", "rules"), "file")) do
      if md:match("%.md$") then
        add("windsurf", join(root, ".windsurf", "rules", md), md)
      end
    end
    for _, md in ipairs(sorted_entries(join(root, ".github", "instructions"), "file")) do
      if md:match("%.instructions%.md$") then
        add("copilot", join(root, ".github", "instructions", md), md)
      end
    end
    if is_file(join(root, ".github", "copilot-instructions.md")) then
      add("copilot", join(root, ".github", "copilot-instructions.md"), "copilot-instructions.md")
    end
    if is_dir(join(root, ".github", "instructions")) then
      local nested = makima.fs.dir(join(root, ".github", "instructions"), { depth = 3 })
      for _, entry in ipairs(nested or {}) do
        if entry[2] == "file" and entry[1]:match("%.instructions%.md$") then
          add("copilot", join(root, ".github", "instructions", entry[1]), entry[1])
        end
      end
    end
  end
  return out
end

-- The project instruction files makima's own loader already reads: the first
-- match in each directory from the git root down to cwd. Importing those again
-- would pay for the same text twice on every request.
function M.already_loaded_rules(cwd)
  local names = {
    "AGENTS.md",
    "CLAUDE.md",
    ".github/copilot-instructions.md",
    "COPILOT.md",
    ".cursorrules",
    ".windsurfrules",
    ".clinerules",
    "CONVENTIONS.md",
    "GEMINI.md",
    "CODING_AGENT.md",
  }
  local loaded = {}
  for _, root in ipairs(ancestors(cwd)) do
    for _, name in ipairs(names) do
      local path = join(root, name)
      if is_file(path) then
        loaded[path] = true
        break
      end
    end
    local local_file = join(root, "AGENTS.local.md")
    if is_file(local_file) then
      loaded[local_file] = true
    end
  end
  return loaded
end

-- Skills shipped by Claude Code marketplace plugins, deduplicated by name
-- (first wins). With `with_dirs`, also those in the other agents' own skill
-- folders, which the skill plugin reads in place only while the `skills` kind
-- is on: copying them then would only leave stale duplicates.
function M.skills(cwd, with_dirs)
  local out = {}
  local seen = {}
  local h = home()
  if with_dirs then
    for _, root in ipairs(ancestors(cwd)) do
      for _, rel in ipairs(M.SKILL_DIRS.project) do
        scan_skills(join(root, rel), out, seen)
      end
    end
    for _, rel in ipairs(h and M.SKILL_DIRS.global or {}) do
      scan_skills(join(h, rel), out, seen)
    end
  end
  if h then
    local installed = read_json(join(h, ".claude", "plugins", "installed_plugins.json"))
    if installed and type(installed.plugins) == "table" then
      for _, entries in pairs(installed.plugins) do
        for _, entry in ipairs(entries) do
          if type(entry.installPath) == "string" then
            scan_skills(join(entry.installPath, "skills"), out, seen)
          end
        end
      end
    end
  end
  return out
end

-- What oh-my-pi's `local` memory backend keeps for a project: the document it
-- consolidates from past sessions, and the lessons its `learn` tool saved.
-- `memory_summary.md` next to them only shortens the first one.
local OMP_MEMORY_FILES = {
  { file = "MEMORY.md", name = "omp-memory", description = "oh-my-pi's long-term memory of this project" },
  { file = "learned.md", name = "omp-learned", description = "lessons oh-my-pi learned in this project" },
}

local function add_omp_memories(out, h, cwd)
  local project_dir = "--" .. cwd:gsub("^[/\\]", ""):gsub("[/\\:]", "-") .. "--"
  local dir = join(h, ".omp", "agent", "memories", project_dir)
  for _, memory in ipairs(OMP_MEMORY_FILES) do
    local path = join(dir, memory.file)
    local content = trim(read(path) or "")
    if content ~= "" then
      out[#out + 1] = {
        source = "omp",
        name = memory.name,
        description = memory.description,
        content = content,
        path = path,
      }
    end
  end
end

-- The memories other agents keep for this project. Claude Code has one
-- `<name>.md` with YAML frontmatter for each, and an index in MEMORY.md.
function M.memories(cwd)
  local out = {}
  local h = home()
  if not h then
    return out
  end
  add_omp_memories(out, h, cwd)
  local root = join(h, ".claude", "projects")
  for _, project_dir in ipairs(sorted_entries(root, "directory")) do
    if M.same_project({ encoded = project_dir }, cwd) then
      local memory_dir = join(root, project_dir, "memory")
      if is_dir(memory_dir) then
        for _, md in ipairs(sorted_entries(memory_dir, "file")) do
          if md:match("%.md$") and md ~= "MEMORY.md" then
            local text = read(join(memory_dir, md))
            if text then
              local name = text:match("\nname:%s*(.-)\r?\n") or md:gsub("%.md$", "")
              local description = text:match("\ndescription:%s*(.-)\r?\n") or ""
              local _, body = M.split_frontmatter(text)
              out[#out + 1] = {
                source = "claude",
                name = name,
                description = description:gsub('^"', ""):gsub('"$', ""),
                content = trim(body),
                path = join(memory_dir, md),
              }
            end
          end
        end
      end
    end
  end
  return out
end

-- Claude encodes a project path as every non-alphanumeric byte replaced with
-- `-` (`C:\Users\x` -> `C--Users-x`). The same encoding names both Claude's
-- and oh-my-pi's project session directories, so it is how a listing is tied
-- back to a project without reading transcript bodies.
function M.encode_project(path)
  return (path:gsub("[^%w]", "-"))
end

local function normalize_project(path)
  local value = path:gsub("\\", "/"):gsub("/+$", "")
  return value:lower()
end

-- VS Code and Continue store a workspace as a percent-encoded URI
-- (`file:///w%3A/projects/x`); transcripts store a plain path. A plain path is
-- returned unchanged. Remote workspaces yield nil, and a multi-root
-- `.code-workspace` file decodes to a path that matches no project directory.
function M.dir_from_uri(value)
  if type(value) ~= "string" or value == "" then
    return nil
  end
  if not value:match("^%a[%w+.-]*://") then
    return value
  end
  local decoded = value:gsub("%%(%x%x)", function(hex)
    return string.char(tonumber(hex, 16))
  end)
  local path = decoded:match("^file://(/.+)$")
  -- `/w:/projects` is a drive path; `/home/x` keeps its root.
  return path and (path:gsub("^/(%a:)", "%1"))
end

-- Whether a listed conversation belongs to `cwd`. Sources that encode the
-- directory in a folder name (Claude, oh-my-pi) are compared by that encoding,
-- the rest by the directory they recorded. A source whose project cannot be
-- known without reading a large transcript body (Cline, Codex) reports none,
-- and is left out of bulk imports rather than pulling in every chat on the
-- machine; it stays available one at a time from the picker.
function M.same_project(entry, cwd)
  if entry.encoded then
    -- Windows paths are case-insensitive, and each session records the cwd as
    -- it was typed, so the encoded directory names can differ only in case.
    local got = entry.encoded:gsub("^%-+", ""):gsub("%-+$", ""):lower()
    local want = M.encode_project(cwd):gsub("^%-+", ""):gsub("%-+$", ""):lower()
    return got == want
  end
  if entry.cwd then
    return normalize_project(entry.cwd) == normalize_project(cwd)
  end
  return false
end

-- Conversation files: enough to list them without reading bodies.
M.conversations = {}

-- Claude Code: `$CLAUDE_CONFIG_DIR|~/.claude/projects/<encoded>/<id>.jsonl`.
function M.conversations.claude(cwd)
  local h = home()
  if not h then
    return {}
  end
  local root = join(env("CLAUDE_CONFIG_DIR") or join(h, ".claude"), "projects")
  local out = {}
  for _, project_dir in ipairs(sorted_entries(root, "directory")) do
    local dir = join(root, project_dir)
    for _, name in ipairs(sorted_entries(dir, "file")) do
      if name:match("%.jsonl$") then
        local path = join(dir, name)
        local meta = makima.fs.metadata(path)
        out[#out + 1] = {
          source = "claude",
          id = name:gsub("%.jsonl$", ""),
          path = path,
          cwd = project_dir:gsub("%-", "/"),
          encoded = project_dir,
          mtime = meta and meta.mtime or 0,
          size = meta and meta.size or 0,
        }
      end
    end
  end
  return out
end

-- Codex: `<root>/sessions/**/rollout-*.jsonl`, metadata in the first record.
function M.conversations.codex(cwd)
  local h = home()
  if not h then
    return {}
  end
  local root = join(h, ".codex", "sessions")
  local out = {}
  for _, year in ipairs(sorted_entries(root, "directory")) do
    for _, month in ipairs(sorted_entries(join(root, year), "directory")) do
      for _, day in ipairs(sorted_entries(join(root, year, month), "directory")) do
        for _, name in ipairs(sorted_entries(join(root, year, month, day), "file")) do
          if name:match("%.jsonl$") then
            local path = join(root, year, month, day, name)
            local meta = makima.fs.metadata(path)
            out[#out + 1] = {
              source = "codex",
              id = name:gsub("%.jsonl$", ""),
              path = path,
              mtime = meta and meta.mtime or 0,
              size = meta and meta.size or 0,
            }
          end
        end
      end
    end
  end
  return out
end

-- oh-my-pi: the rollout's first `session` record carries id, cwd and title.
function M.conversations.omp(cwd)
  local h = home()
  if not h then
    return {}
  end
  local root = join(h, ".omp", "agent", "sessions")
  local out = {}
  for _, project_dir in ipairs(sorted_entries(root, "directory")) do
    for _, name in ipairs(sorted_entries(join(root, project_dir), "file")) do
      if name:match("%.jsonl$") then
        local path = join(root, project_dir, name)
        local meta = makima.fs.metadata(path)
        out[#out + 1] = {
          source = "omp",
          id = name:gsub("%.jsonl$", ""),
          path = path,
          encoded = project_dir,
          mtime = meta and meta.mtime or 0,
          size = meta and meta.size or 0,
        }
      end
    end
  end
  return out
end

-- Gemini CLI: `~/.gemini/tmp/<hash>/chats/session-*.jsonl`, or `.json` before
-- v0.39, with the project root in a sibling `.project_root` file when the CLI
-- wrote one. A chat the CLI carried over to `.jsonl` is listed once.
function M.conversations.gemini(cwd)
  local h = home()
  if not h then
    return {}
  end
  local root = join(h, ".gemini", "tmp")
  local out = {}
  for _, hash in ipairs(sorted_entries(root, "directory")) do
    local dir = join(root, hash)
    local project = read(join(dir, ".project_root"))
    if project then
      project = project:gsub("%s+$", "")
    end
    local names = sorted_entries(join(dir, "chats"), "file")
    local listed = {}
    for _, name in ipairs(names) do
      listed[name] = true
    end
    for _, name in ipairs(names) do
      if name:match("^session%-.+%.jsonl$") or (name:match("^session%-.+%.json$") and not listed[name .. "l"]) then
        local path = join(dir, "chats", name)
        local meta = makima.fs.metadata(path)
        out[#out + 1] = {
          source = "gemini",
          id = name:gsub("%.jsonl?$", ""),
          path = path,
          cwd = project and project ~= "" and project or nil,
          mtime = meta and meta.mtime or 0,
          size = meta and meta.size or 0,
        }
      end
    end
  end
  return out
end

-- Cline: one task directory per conversation in VS Code global storage.
function M.conversations.cline(cwd)
  local editors = editor_config_dir()
  if not editors then
    return {}
  end
  local out = {}
  for _, editor in ipairs({ "Code", "Code - Insiders", "VSCodium", "Cursor" }) do
    local root = join(editors, editor, "User", "globalStorage", "saoudrizwan.claude-dev", "tasks")
    for _, task in ipairs(sorted_entries(root, "directory")) do
      local history = join(root, task, "ui_messages.json")
      if is_file(history) then
        local meta = makima.fs.metadata(history)
        out[#out + 1] = {
          source = "cline",
          id = task,
          path = history,
          mtime = meta and meta.mtime or 0,
          size = meta and meta.size or 0,
        }
      end
    end
  end
  return out
end

-- Copilot Chat (VS Code): `workspaceStorage/<hash>/chatSessions/<id>.jsonl`.
function M.conversations.copilot(cwd)
  local editors = editor_config_dir()
  if not editors then
    return {}
  end
  local out = {}
  for _, editor in ipairs({ "Code", "Code - Insiders", "VSCodium" }) do
    local root = join(editors, editor, "User", "workspaceStorage")
    for _, workspace in ipairs(sorted_entries(root, "directory")) do
      local dir = join(root, workspace, "chatSessions")
      local folder = read_json(join(root, workspace, "workspace.json"))
      for _, name in ipairs(sorted_entries(dir, "file")) do
        if name:match("%.jsonl$") or name:match("%.json$") then
          local path = join(dir, name)
          local meta = makima.fs.metadata(path)
          out[#out + 1] = {
            source = "copilot",
            id = name:gsub("%.jsonl$", ""):gsub("%.json$", ""),
            path = path,
            cwd = folder and M.dir_from_uri(folder.folder or folder.workspace),
            mtime = meta and meta.mtime or 0,
            size = meta and meta.size or 0,
          }
        end
      end
    end
  end
  return out
end

-- Continue: `~/.continue/sessions/<id>.json` with its own history array, and a
-- `sessions.json` index that names each one's directory.
function M.conversations.continue(cwd)
  local h = home()
  if not h then
    return {}
  end
  local root = join(h, ".continue", "sessions")
  local directories = {}
  for _, entry in ipairs(read_json(join(root, "sessions.json")) or {}) do
    directories[entry.sessionId] = entry.workspaceDirectory
  end
  local out = {}
  for _, name in ipairs(sorted_entries(root, "file")) do
    if name:match("%.json$") and name ~= "sessions.json" then
      local path = join(root, name)
      local meta = makima.fs.metadata(path)
      local id = name:gsub("%.json$", "")
      out[#out + 1] = {
        source = "continue",
        id = id,
        path = path,
        cwd = M.dir_from_uri(directories[id]),
        mtime = meta and meta.mtime or 0,
        size = meta and meta.size or 0,
      }
    end
  end
  return out
end

M.CONVERSATION_SOURCES = {
  { name = "claude", scan = M.conversations.claude },
  { name = "codex", scan = M.conversations.codex },
  { name = "omp", scan = M.conversations.omp },
  { name = "gemini", scan = M.conversations.gemini },
  { name = "cline", scan = M.conversations.cline },
  { name = "copilot", scan = M.conversations.copilot },
  { name = "continue", scan = M.conversations.continue },
}

-- Every listed conversation, newest first, filtered to `source`, and to the
-- conversations recorded for `cwd` when `only_project` is set. The project
-- filter is what keeps a bulk import from pulling in every chat the machine
-- ever wrote; a conversation whose project cannot be read without the body is
-- excluded, and remains available through the unfiltered picker.
function M.list_conversations(cwd, source, only_project)
  local out = {}
  for _, entry in ipairs(M.CONVERSATION_SOURCES) do
    if not source or source == entry.name then
      for _, conversation in ipairs(entry.scan(cwd)) do
        if not only_project or M.same_project(conversation, cwd) then
          out[#out + 1] = conversation
        end
      end
    end
  end
  table.sort(out, function(a, b)
    return a.mtime > b.mtime
  end)
  return out
end

return M
