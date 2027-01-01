-- Inherit what another coding harness already left on disk: rules, skills, MCP
-- servers, memories and conversations from .claude, .cursor, .windsurf,
-- .gemini, .codex, .cline, .github (Copilot), VS Code workspace storage and
-- oh-my-pi.
--
-- Nothing is taken unless the user turns its kind on in `plugins.inherit`.
-- Then global rules join the system prompt from where they are, and once per
-- launch this project's conversations and memories are converted into makima's
-- own stores. Skills and MCP servers are read in place, by the skill plugin
-- through its `skill.dirs` slot and by the MCP client, which reads `mcp`
-- itself. `/inherit` copies what the user asks for into makima's own files.
-- The model has no tool for this: what it could add, like an MCP server a
-- repository ships, is for the user to decide.

local H = require("inherit_helpers")
local T = require("inherit_transcripts")

local IMPORT_MARKER = "<!-- imported by makima /inherit from "
local IMPORT_END = "<!-- /imported -->"
local MAX_RULE_BYTES = 512 * 1024
-- Enough of a transcript to hold its title or first message without loading
-- a long chat whole.
local PREVIEW_BYTES = 128 * 1024
local UNTITLED = "(untitled)"
local IMPORTED_TITLE = "Imported session"
local NO_PROJECT = "project not recorded"
local ALREADY_IMPORTED = "already imported"
local ALREADY_EXISTS = "already exists"
local LEDGER_FILE = "inherit.json"
local MAX_NAMED_SESSIONS = 3

local options = makima.api.register_options({
  mcp = {
    default = false,
    desc = "At startup, connect the MCP servers other coding agents have in your home directory.",
  },
  memories = {
    default = false,
    desc = "At launch, import the memories Claude Code and oh-my-pi keep for this project.",
  },
  rules = { default = false, desc = "Add the global instruction files of other coding agents to the system prompt." },
  sessions = { default = false, desc = "At launch, import this project's conversations from other coding agents." },
  skills = { default = false, desc = "Offer the skills in the skill folders of other coding agents." },
})

if options.skills then
  makima.api.set_slot("skill.dirs", function(prev)
    local dirs = prev()
    -- First, so makima's own folders win on a name.
    for kind, rels in pairs(H.SKILL_DIRS) do
      for i, rel in ipairs(rels) do
        table.insert(dirs[kind], i, rel)
      end
    end
    return dirs
  end)
end

local function announce(msg)
  makima.notify(msg)
  makima.log.info(msg)
end

local function read_head(path)
  local bytes = makima.fs.read_bytes(path, { len = PREVIEW_BYTES })
  return bytes and buffer.tostring(bytes)
end

-- A command or keymap invocation may have no agent target, so fall back to the
-- process cwd exactly like the bundled skill plugin does for its pickers.
local function cwd_of(ctx)
  if ctx then
    local ok, dir = pcall(ctx.resolve_path, ctx, ".")
    if ok and dir then
      return dir
    end
  end
  return makima.uv.cwd()
end

-- -- import writers ----------------------------------------------------------

-- The text of one of makima's own files, or "" when there is none yet. Nil
-- and an error when it is there and cannot be read: writing then would put
-- the import in place of what the user has.
local function read_own(path)
  local text, err = makima.fs.read(path)
  if text then
    return text
  end
  local meta, stat_err = makima.fs.metadata(path)
  if not meta and not stat_err then
    return ""
  end
  return nil, "cannot read " .. path .. ": " .. tostring(err or stat_err)
end

-- Appends a foreign rule to its `target` inside a marked block: makima's
-- global AGENTS.md for a rule the other agent applies everywhere, the
-- project's AGENTS.local.md for one a repository keeps. A block already there
-- is replaced, so re-running is idempotent.
local function import_rule(rule)
  local text, err = makima.fs.read(rule.path)
  if not text then
    return nil, "read error: " .. tostring(err)
  end
  if #text > MAX_RULE_BYTES then
    return nil, "larger than " .. MAX_RULE_BYTES .. " bytes"
  end
  local path = rule.target
  local existing, read_err = read_own(path)
  if not existing then
    return nil, read_err
  end
  local marker = IMPORT_MARKER .. rule.path .. " -->"
  local block = marker .. "\n" .. text:gsub("%s+$", "") .. "\n" .. IMPORT_END .. "\n"
  local start_at = existing:find(marker, 1, true)
  if start_at then
    -- Without its end, the block cannot be told from what the user wrote after it.
    local close_at = existing:find(IMPORT_END, start_at, true)
    if not close_at then
      return nil, path .. " has the start of an earlier import of " .. rule.path .. " but not its end"
    end
    local resume = existing:find("\n", close_at, true)
    existing = existing:sub(1, start_at - 1) .. block .. (resume and existing:sub(resume + 1) or "")
  else
    existing = existing .. (existing == "" and "" or "\n") .. block
  end
  makima.fs.mkdir(makima.fs.dirname(path), { parents = true })
  local ok, werr = makima.fs.atomic_write(path, existing)
  if not ok then
    return nil, "write error: " .. tostring(werr)
  end
  return true
end

-- Skills go to `<project>/.makima/skills/<name>/SKILL.md`, a tree makima's own
-- skill tool already scans. The file is copied as it is, so its frontmatter
-- (a description, whether the model may call it) says the same here.
local function import_skill(skill, cwd)
  local target, target_err = H.skill_target(cwd, skill.name)
  if not target then
    return nil, target_err
  end
  if makima.fs.metadata(target) then
    return nil, ALREADY_EXISTS
  end
  local body = skill.text
  if not skill.has_frontmatter then
    body = "---\nname: " .. skill.name .. "\ndescription: \n---\n" .. body
  end
  local ok, err = makima.fs.mkdir(makima.fs.dirname(target), { parents = true })
  if ok then
    ok, err = makima.fs.atomic_write(target, body)
  end
  if not ok then
    return nil, "write error: " .. tostring(err)
  end
  return true
end

-- Memories reuse makima's own on-disk format, so `/memory` and the memory tool
-- pick them up with no extra glue.
local function import_memory(memory, cwd)
  local ok, helpers = pcall(require, "memory_helpers")
  if not ok then
    return nil, "memory plugin is disabled"
  end
  local state = makima.env.state_dir()
  if not state then
    return nil, "cannot resolve makima state dir"
  end
  local root = makima.fs.root(cwd, ".git") or cwd
  local memories = makima.fs.joinpath(state, "projects", helpers.project_id(root), "memories")
  local name = memory.name:gsub("[^%w%-_]", "-"):sub(1, 60) .. ".md"
  local path = makima.fs.joinpath(memories, name)
  if makima.fs.metadata(path) then
    return nil, ALREADY_EXISTS
  end
  makima.fs.mkdir(memories, { parents = true })
  local content = helpers.encode_frontmatter({ "imported" }) .. memory.content
  local wok, err = makima.fs.atomic_write(path, content)
  if not wok then
    return nil, "write error: " .. tostring(err)
  end
  return true
end

-- Saves one converted transcript as a stored session and returns its id. The
-- transcript's own project wins when it records one, so a chat resumes in the
-- directory it belongs to; otherwise it falls back to the project the command
-- ran in, unless `require_project` is set and it is skipped instead.
local function import_conversation(conversation, cwd, require_project)
  local convert = T.CONVERTERS[conversation.source]
  if not convert then
    return nil, "no converter for " .. conversation.source
  end
  if conversation.size > H.MAX_TRANSCRIPT_BYTES then
    return nil, "transcript is larger than " .. (H.MAX_TRANSCRIPT_BYTES / 1048576) .. " MB"
  end
  local text, err = makima.fs.read(conversation.path)
  if not text then
    return nil, "read error: " .. tostring(err)
  end
  local converted = convert(text)
  if #converted.messages == 0 then
    return nil, "no messages"
  end
  -- Gemini keeps the project beside the transcript rather than inside it, so a
  -- scan that found one hands it over.
  local project = H.dir_from_uri(converted.cwd or conversation.cwd)
  if not project and require_project then
    return nil, "transcript records no project directory"
  end
  -- Dated by the transcript, or a bulk import would bury the sessions the user
  -- was actually in. The file's date is the date of a copy as often as not.
  local title = T.title(converted) or IMPORTED_TITLE
  local mtime = math.floor(conversation.mtime)
  local id, import_err = makima.session.import(converted.messages, {
    key = conversation.path,
    cwd = project or cwd,
    title = title,
    created_at = converted.started_at or mtime,
    updated_at = converted.ended_at or mtime,
  })
  if import_err == ALREADY_IMPORTED then
    return nil, ALREADY_IMPORTED
  elseif not id then
    return nil, "import error: " .. tostring(import_err)
  end
  return id, title
end

-- -- automatic pass ----------------------------------------------------------
--
-- The ledger remembers, per foreign file, the directory it belongs to and
-- whether it was dealt with, so a launch opens only transcripts that changed.
-- It also keeps a session or memory the user deleted here from coming back.
-- Losing it costs one rescan.

local function recorded_cwd(conversation)
  -- `encoded` is a lossy folder name; the transcript has the real path.
  if conversation.cwd and not conversation.encoded then
    return conversation.cwd
  end
  local head = read_head(conversation.path)
  return head and T.recorded_cwd(conversation.source, head)
end

local function ledger_path()
  local state = makima.env.state_dir()
  return state and makima.fs.joinpath(state, LEDGER_FILE)
end

local function read_ledger(path)
  local text = makima.fs.read(path)
  local ok, ledger = pcall(makima.json.decode, text or "")
  return ok and type(ledger) == "table" and ledger or {}
end

-- Another makima may have saved since this one read, so what either of them
-- imported stays imported.
local function save_ledger(path, ledger)
  for key, saved in pairs(read_ledger(path)) do
    local ours = ledger[key]
    if not ours or (saved.imported and not ours.imported) then
      ledger[key] = saved
    end
  end
  local ok, err = makima.fs.atomic_write(path, makima.json.encode(ledger))
  if not ok then
    makima.log.warn("cannot save " .. path .. ": " .. tostring(err))
  end
end

local function pending_conversations(ledger, cwd)
  local pending = {}
  for _, conversation in ipairs(H.list_conversations(cwd)) do
    local entry = ledger[conversation.path]
    if not entry or (not entry.imported and entry.mtime ~= conversation.mtime) then
      entry = { mtime = conversation.mtime, cwd = recorded_cwd(conversation) }
      ledger[conversation.path] = entry
    end
    if not entry.imported and not entry.unusable and H.same_project({ cwd = entry.cwd }, cwd) then
      pending[#pending + 1] = conversation
    end
  end
  return pending
end

local function import_pending(ledger, pending, cwd)
  local titles = {}
  for _, conversation in ipairs(pending) do
    -- One transcript a converter chokes on must not end the pass for the rest.
    local ok, id, detail = pcall(import_conversation, conversation, cwd)
    local entry = ledger[conversation.path]
    if not ok then
      makima.log.warn("inherit failed on " .. conversation.path .. ": " .. tostring(id))
      entry.unusable = true
    elseif id then
      titles[#titles + 1] = detail
      entry.imported = true
    elseif detail == ALREADY_IMPORTED then
      entry.imported = true
    else
      makima.log.info("inherit skipped " .. conversation.path .. ": " .. tostring(detail))
      -- An error may pass; an empty or oversized transcript stays so until it
      -- changes.
      entry.unusable = not detail:find("error", 1, true) or nil
    end
  end
  return titles
end

local function import_new_memories(ledger, cwd)
  for _, memory in ipairs(H.memories(cwd)) do
    if not ledger[memory.path] then
      local _, err = import_memory(memory, cwd)
      if not (err and err:find("error", 1, true)) then
        ledger[memory.path] = { imported = true }
      end
    end
  end
end

local function sessions_note(titles)
  local named = {}
  for i = 1, math.min(#titles, MAX_NAMED_SESSIONS) do
    named[i] = titles[i]
  end
  if #titles > MAX_NAMED_SESSIONS then
    named[#named + 1] = "and " .. (#titles - MAX_NAMED_SESSIONS) .. " more"
  end
  return string.format(
    "Inherited %d session%s from other agents: %s. /sessions lists them",
    #titles,
    #titles == 1 and "" or "s",
    table.concat(named, ", ")
  )
end

local pass_lock = makima.async.semaphore(1)

local function inherit_project(cwd)
  local path = ledger_path()
  if not path or not cwd then
    return
  end
  local permit = pass_lock:acquire()
  local ledger = read_ledger(path)
  local function save()
    save_ledger(path, ledger)
  end

  if options.memories then
    import_new_memories(ledger, cwd)
  end
  if options.sessions then
    local pending = pending_conversations(ledger, cwd)
    -- Saved before the slow part, so a pass cut short resumes from here.
    save()
    local titles = import_pending(ledger, pending, cwd)
    if #titles > 0 then
      announce(sessions_note(titles))
    end
  end
  save()
  permit:release()
end

-- What `/inherit` imported by hand goes into the ledger too, or a launch with
-- `sessions` or `memories` on would bring back a chat or a memory the user
-- deleted since.
local function remember_imported(items)
  local path = ledger_path()
  if not path or #items == 0 then
    return
  end
  local permit = pass_lock:acquire()
  local ledger = read_ledger(path)
  for _, item in ipairs(items) do
    ledger[item.path] = { imported = true, mtime = item.mtime }
  end
  save_ledger(path, ledger)
  permit:release()
end

if options.sessions or options.memories then
  makima.api.create_autocmd("SessionFocusChanged", {
    callback = function(ev)
      -- Only the first focus of a run has no previous session.
      if not ev.data.previous_session_id then
        inherit_project(makima.uv.cwd())
      end
    end,
  })
  makima.api.create_autocmd("SessionCwdChanged", {
    callback = function(ev)
      inherit_project(ev.data.cwd)
    end,
  })
end

-- A file `/inherit` already copied into makima's own AGENTS.md is skipped, and
-- so is a second copy of the same text: users often share one file by hand.
local function global_rules_prompt()
  local dir = makima.env.config_dir()
  local own = dir and makima.fs.read(makima.fs.joinpath(dir, H.RULE_FILE)) or ""
  local seen = { [own] = true, [""] = true }
  local out = {}
  for _, rule in ipairs(H.global_rules()) do
    local text = makima.fs.read(rule.path)
    if
      text
      and #text <= MAX_RULE_BYTES
      and not seen[text]
      and text:find("%S")
      and not own:find(IMPORT_MARKER .. rule.path .. " -->", 1, true)
    then
      seen[text] = true
      out[#out + 1] = "\n\nGlobal instructions (" .. rule.path .. "):\n" .. text
    end
  end
  return #out > 0 and table.concat(out) or nil
end

if options.rules then
  makima.api.register_prompt_hint({
    prompt = "system",
    slot = "after_instructions",
    content = global_rules_prompt,
  })
end

-- -- shared plan -------------------------------------------------------------

local function build_plan(cwd)
  local loaded = H.already_loaded_rules(cwd)
  -- Global files already reach the prompt from where they are.
  local rules = options.rules and {} or H.global_rules()
  for _, rule in ipairs(H.project_rules(cwd)) do
    if not loaded[rule.path] then
      rules[#rules + 1] = rule
    end
  end
  local configured = H.makima_mcp_names(cwd)
  local mcp = {}
  -- With `mcp` on, they start from where they are already.
  for _, server in ipairs(options.mcp and {} or H.mcp_servers(cwd)) do
    if server.target and not configured[server.name] then
      mcp[#mcp + 1] = server
    end
  end
  table.sort(mcp, function(a, b)
    return a.name < b.name
  end)
  return {
    rules = rules,
    skills = H.skills(cwd, not options.skills),
    mcp = mcp,
    memories = H.memories(cwd),
    conversations = H.list_conversations(cwd),
  }
end

-- -- import actions ----------------------------------------------------------

-- Why a server cannot be copied, if it cannot. `mcp.toml` takes a command and
-- a URL as they are. A project's `mcp.toml` is in the repository, so a value
-- in plain text there is one `git add` away from everybody who clones it.
local function mcp_refusal(server)
  if server.needs_expansion then
    return "its command or URL has a variable, which mcp.toml does not expand"
  elseif server.project and server.plain_values then
    return "it keeps values in plain text, and " .. server.target .. " is in the repository"
  end
end

-- Each server goes to the `mcp.toml` of its `target`. Returns the names added,
-- the files written and what was refused, or nil and why nothing was added.
local function import_mcp(servers)
  if #servers == 0 then
    return nil, "no new MCP servers found"
  end
  local by_target, refused = {}, {}
  for _, server in ipairs(servers) do
    local reason = mcp_refusal(server)
    if reason then
      refused[#refused + 1] = server.name .. ": " .. reason
    else
      by_target[server.target] = by_target[server.target] or {}
      table.insert(by_target[server.target], server)
    end
  end
  local merged = {}
  for path, list in pairs(by_target) do
    local existing, err = read_own(path)
    if not existing then
      return nil, err
    end
    local result, merge_err = makima.mcp.merge(existing, list)
    if not result then
      return nil, path .. ": " .. tostring(merge_err)
    end
    merged[path] = result
  end
  local done = { added = {}, written = {}, refused = refused }
  for path, result in pairs(merged) do
    if #result.added > 0 then
      makima.fs.mkdir(makima.fs.dirname(path), { parents = true })
      local ok, err = makima.fs.atomic_write(path, result.text)
      if not ok then
        return nil, "write error: " .. tostring(err)
      end
      table.move(result.added, 1, #result.added, #done.added + 1, done.added)
      done.written[#done.written + 1] = path
    end
  end
  if #done.added == 0 then
    return nil, #refused > 0 and table.concat(refused, "; ") or "already configured"
  end
  table.sort(done.added)
  table.sort(done.written)
  return done
end

-- What a copy did, with each file named: one in the repository is for the
-- user to keep out of git or share.
local function mcp_report(done, cwd)
  local root = H.project_root(cwd)
  local lines = { "Added " .. table.concat(done.added, ", ") .. " to " .. table.concat(done.written, " and ") }
  for _, path in ipairs(done.written) do
    if path:sub(1, #root) == root then
      lines[#lines + 1] = path .. " is in the repository: keep it out of git unless the project should share it"
    end
  end
  for _, reason in ipairs(done.refused) do
    lines[#lines + 1] = "Not copied: " .. reason
  end
  lines[#lines + 1] = "Restart makima to connect them"
  return table.concat(lines, ". ")
end

local function tally_line(kind, items, apply)
  local done, skipped = 0, 0
  for _, item in ipairs(items) do
    local ok = apply(item)
    if ok then
      done = done + 1
    else
      skipped = skipped + 1
    end
  end
  return string.format("%s: %d imported, %d skipped", kind, done, skipped)
end

-- Imports this project's conversations. Each session records the directory its
-- transcript names, so a chat resumes where it belongs.
local function import_project_conversations(cwd)
  local conversations = H.list_conversations(cwd, nil, true)
  local imported = {}
  local tally = tally_line("conversations", conversations, function(conversation)
    local id, detail = import_conversation(conversation, cwd)
    if id or detail == ALREADY_IMPORTED then
      imported[#imported + 1] = conversation
    end
    return id ~= nil
  end)
  remember_imported(imported)
  return tally
end

-- Imports every conversation on the machine, each into the project it recorded.
-- A transcript that names no project is skipped: there is nowhere to resume it,
-- and guessing this project would mix unrelated chats into it. Rows that name a
-- directory that no longer exists are skipped for the same reason.
local function import_every_conversation()
  local conversations = H.list_conversations(nil, nil, false)
  local done, skipped_dup, skipped = 0, 0, 0
  local reasons = {}
  local imported = {}
  for _, conversation in ipairs(conversations) do
    -- The second return is the title on success and an error on failure, so
    -- only the id (and a successful call) says which happened.
    local id, reason = import_conversation(conversation, nil, true)
    if id then
      done = done + 1
      imported[#imported + 1] = conversation
    elseif reason == ALREADY_IMPORTED then
      skipped_dup = skipped_dup + 1
      imported[#imported + 1] = conversation
    else
      -- A chat with no project, an unreadable one and an oversized one are
      -- different outcomes, so each is reported rather than summed.
      skipped = skipped + 1
      reasons[tostring(reason)] = (reasons[tostring(reason)] or 0) + 1
    end
  end
  remember_imported(imported)
  local summary =
    string.format("conversations: %d imported, %d already imported, %d skipped", done, skipped_dup, skipped)
  local details = {}
  for reason, count in pairs(reasons) do
    details[#details + 1] = string.format("%s (%d)", reason, count)
  end
  if #details > 0 then
    table.sort(details)
    summary = summary .. ": " .. table.concat(details, ", ")
  end
  return summary
end

-- Runs every importer once. Rules, skills and memories skip anything already
-- present, and MCP only appends servers the config does not have, so a second
-- run is a no-op rather than a duplicate. Conversations are limited to this
-- project; every chat on the machine is its own subcommand. Returns a per-kind
-- tally so the caller can report what happened.
local function inherit_all(cwd)
  local plan = build_plan(cwd)
  local memories = {}
  local tally = {
    tally_line("rules", plan.rules, import_rule),
    tally_line("skills", plan.skills, function(skill)
      return import_skill(skill, cwd)
    end),
    tally_line("memories", plan.memories, function(memory)
      local ok, err = import_memory(memory, cwd)
      if ok or err == ALREADY_EXISTS then
        memories[#memories + 1] = memory
      end
      return ok
    end),
  }
  remember_imported(memories)

  if #plan.mcp > 0 then
    local done, err = import_mcp(plan.mcp)
    tally[#tally + 1] = "mcp: " .. (done and mcp_report(done, cwd) or tostring(err))
  else
    tally[#tally + 1] = "mcp: nothing new"
  end

  tally[#tally + 1] = import_project_conversations(cwd)
  return tally
end

-- The project a conversation records, tidied for display: sources that encode
-- it in a folder name lose the drive colon and gain repeated slashes.
local function project_line(cwd)
  if not cwd then
    return NO_PROJECT
  end
  return (cwd:gsub("/+", "/"):gsub("^(%a)/", "%1:/"))
end

-- {report} says what a successful {apply} did, when more than its name.
local function pick_and_apply(cwd, items, apply, describe, report)
  if #items == 0 then
    makima.notify("Nothing to inherit here")
    return
  end
  local rows = {}
  for _, item in ipairs(items) do
    rows[#rows + 1] = {
      label = item.name or item.label or item.id,
      detail = describe(item),
      section = item.source,
      age = item.age,
    }
  end
  local event = makima.ui.open_list_picker(rows, {
    title = " Import ",
    footer = { { "Enter", "import" }, { "Esc", "close" } },
  })
  if event.type ~= "choice" then
    return
  end
  local ok, err = apply(items[event.index])
  if ok then
    local imported = items[event.index]
    announce(report and report(ok) or ("Imported " .. (imported.name or imported.label or imported.id)))
  else
    announce("Import failed: " .. tostring(err))
  end
end

-- One table of subcommands, so an unknown argument is answered rather than
-- silently opening the picker: a typo used to look like `/inherit` ignoring it.
local SUBCOMMANDS = {
  ["import-mcp"] = function(cwd)
    local done, err = import_mcp(build_plan(cwd).mcp)
    if done then
      announce(mcp_report(done, cwd))
    else
      announce("MCP import: " .. tostring(err))
    end
  end,
  all = function(cwd)
    announce(table.concat(inherit_all(cwd), "; "))
  end,
  conversations = function()
    announce(import_every_conversation())
  end,
}

local function run_picker(cwd)
  local plan = build_plan(cwd)
  local items = {
    {
      label = "Rules (" .. #plan.rules .. ")",
      detail = "into makima's AGENTS.md, or this project's AGENTS.local.md for its own",
    },
    { label = "Skills (" .. #plan.skills .. ")", detail = "copy into this project's .makima/skills" },
    { label = "MCP servers (" .. #plan.mcp .. ")", detail = "copy one into makima's mcp.toml" },
    {
      label = "Memories (" .. #plan.memories .. ")",
      detail = "what Claude Code and oh-my-pi remember of this project",
    },
    { label = "Conversations (" .. #plan.conversations .. ")", detail = "import as resumable sessions" },
  }
  local event = makima.ui.open_list_picker(items, {
    title = " Inherit from other harnesses ",
    footer = { { "Enter", "choose" }, { "Esc", "close" } },
  })
  if event.type ~= "choice" then
    return
  end
  if event.index == 1 then
    pick_and_apply(cwd, plan.rules, import_rule, function(rule)
      return rule.source .. " · " .. rule.path .. " to " .. rule.target
    end)
  elseif event.index == 2 then
    pick_and_apply(cwd, plan.skills, function(skill)
      return import_skill(skill, cwd)
    end, function(skill)
      return skill.description ~= "" and skill.description or skill.location
    end)
  elseif event.index == 3 then
    -- Where it comes from and where it goes, and none of its values.
    pick_and_apply(cwd, plan.mcp, function(server)
      return import_mcp({ server })
    end, function(server)
      return server.origin .. " to " .. server.target
    end, function(done)
      return mcp_report(done, cwd)
    end)
  elseif event.index == 4 then
    pick_and_apply(cwd, plan.memories, function(memory)
      local ok, err = import_memory(memory, cwd)
      if ok or err == ALREADY_EXISTS then
        remember_imported({ memory })
      end
      return ok, err
    end, function(memory)
      return memory.description ~= "" and memory.description or memory.path
    end)
  elseif event.index == 5 then
    -- The label is the title the imported session will carry, read from the
    -- transcript's head; the id is a UUID and says nothing about the chat.
    for _, conversation in ipairs(plan.conversations) do
      local head = read_head(conversation.path)
      conversation.label = (head and T.preview_title(conversation.source, head)) or UNTITLED
      conversation.age = conversation.mtime > 0 and makima.time.at(math.floor(conversation.mtime)) or nil
    end
    pick_and_apply(cwd, plan.conversations, function(conversation)
      local id, detail = import_conversation(conversation, cwd)
      if id or detail == ALREADY_IMPORTED then
        remember_imported({ conversation })
      end
      return id, detail
    end, function(conversation)
      return project_line(conversation.cwd)
    end)
  end
end

makima.api.register_command({
  name = "/inherit",
  description = "Import rules, skills, MCP servers, memories and conversations left by other coding harnesses",
  tui_only = true,
  arguments = {
    {
      name = "subcommand",
      type = "string",
      optional = true,
      completion = {
        items = {
          { label = "all", insertion = "all", description = "Import every kind at once" },
          { label = "conversations", insertion = "conversations", description = "Import every chat on the machine" },
          { label = "import-mcp", insertion = "import-mcp", description = "Append MCP servers to mcp.toml" },
        },
      },
    },
  },
  handler = function(opts, ctx)
    local cwd = cwd_of(ctx)
    local sub = opts.values.subcommand
    if sub then
      local run = SUBCOMMANDS[sub]
      if not run then
        announce("Unknown /inherit argument " .. sub .. "; try all, conversations or import-mcp")
        return
      end
      run(cwd)
      return
    end
    run_picker(cwd)
  end,
})
