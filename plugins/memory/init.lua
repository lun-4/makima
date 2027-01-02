local ToolView = require("makima.tool_view")
local helpers = require("memory_helpers")

local WRITE_TOOLS = { "write", "edit", "multiedit", "edit_lines", "insert_lines" }

local function memories_path_suffix(cwd)
  local root = makima.fs.root(cwd, ".git") or cwd
  return "projects/" .. helpers.project_id(root) .. "/memories"
end

-- Notes live outside cwd, where file-write tools normally prompt; pre-allow
-- them here so the agent can edit notes directly.
local function register_write_rules()
  local state = makima.env.state_dir()
  if not state then
    return
  end
  local dir = makima.fs.joinpath(state, memories_path_suffix(makima.uv.cwd()))
  for _, tool in ipairs(WRITE_TOOLS) do
    makima.api.register_permission_rule({ tool = tool, scope = dir .. "/**" })
  end
end
register_write_rules()

local function resolve_dir(cwd)
  local suffix = memories_path_suffix(cwd or makima.uv.cwd())
  local state = makima.env.state_dir()
  if not state then
    return nil, "cannot resolve state dir"
  end
  return makima.fs.joinpath(state, suffix)
end

makima.api.register_prompt_hint({
  prompt = "system",
  slot = "after_instructions",
  content = function()
    local dir = resolve_dir()
    if not dir then
      return nil
    end
    local tag_line = helpers.format_tag_line(dir, helpers.MAX_TAGS)
    if not tag_line then
      return nil
    end
    return "\n\nMemory tags (memory tool, `read tags=[...]`): " .. tag_line .. "\n"
  end,
})

makima.api.register_prompt_hint({
  slot = "tool_usage",
  content = "- Proactively save non-obvious project gotchas and architecture decisions to **memory**.",
})

local function render_content(content, path, ctx)
  local buf = makima.ui.buf()
  local view = ToolView.new(buf, ToolView.tool_opts(ctx, "other"))

  if not view:set_document(content, path) then
    view:append_text(content)
  end
  view:finish()
  return buf
end

local function cmd_read(path, dir, ctx)
  local file_path, err = helpers.safe_resolve(dir, path)
  if not file_path then
    return nil, err
  end
  local content, err = makima.fs.read(file_path)
  if not content then
    return nil, "read error: " .. err
  end
  local formatted =
    helpers.cap_read_output(helpers.format_read_entry(path, #content, content), helpers.CAP_HINT_REWRITE, ctx)
  return {
    llm_output = formatted,
    body = render_content(formatted, path, ctx),
  }
end

local function cmd_write(path, content, tags, dir, ctx)
  local file_path, err = helpers.safe_resolve(dir, path)
  if not file_path then
    return nil, err
  end

  local size_err = helpers.validate_write_size(content)
  if size_err then
    return nil, size_err
  end
  local normalized, tag_err, note = helpers.validate_write_tags(tags or {})
  if tag_err then
    return nil, tag_err
  end
  local full = helpers.encode_frontmatter(normalized) .. content
  makima.fs.mkdir(dir, { parents = true })
  local ok, write_err = makima.fs.atomic_write(file_path, full)
  if not ok then
    return nil, "write error: " .. tostring(write_err)
  end
  return {
    llm_output = "wrote "
      .. path
      .. " (tags: "
      .. (#normalized > 0 and table.concat(normalized, ", ") or "none")
      .. ")"
      .. (note and ("; " .. note) or ""),
    body = render_content(content, path, ctx),
  }
end

local function cmd_delete(path, dir)
  local file_path, err = helpers.safe_resolve(dir, path)
  if not file_path then
    return nil, err
  end
  if not makima.fs.metadata(file_path) then
    return nil, "'" .. path .. "' does not exist"
  end
  local ok, rm_err = makima.fs.rm(file_path)
  if not ok then
    return nil, "delete error: " .. tostring(rm_err)
  end
  return "deleted " .. path
end

local function with_dir(res, dir)
  local prefix = "dir: " .. dir .. "\n\n"
  if type(res) == "string" then
    return prefix .. res
  end
  res.llm_output = prefix .. res.llm_output
  return res
end

makima.api.register_tool({
  name = "memory",
  description = "Persistent, project-scoped scratchpad for learnings, patterns, decisions, and gotchas across sessions.\n\n"
    .. "- Notes are retrieved by tag; reuse the tags from your system prompt when they fit.\n"
    .. "- Save important context before compaction or to build up project knowledge.\n"
    .. "- Keep entries concise and current. Delete outdated information.\n"
    .. "- Notes are plain files; `list` and `read` report the dir, so use the edit tool on `<dir>/<name>` for targeted changes.",

  schema = {
    type = "object",
    properties = {
      command = {
        -- No enum: the host would reject an unknown command before `validate_input` can add its hint.
        type = "string",
        description = "- `list [tags]`: tag-grouped index, no bodies.\n"
          .. "- `read path|tags`: one body (path) or collated bodies (tags).\n"
          .. "- `write path tags content`: create or overwrite a note.\n"
          .. "- `delete path`",
        required = true,
      },
      path = {
        type = "string",
        description = "Relative path, e.g. 'architecture.md'.",
      },
      content = { type = "string", description = "Body for write (frontmatter added automatically)." },
      tags = {
        type = "array",
        items = { type = "string" },
        description = "snake_case tags. Filter for list/read; assigned on write (defaults to filename stem).",
      },
    },
  },

  header = function(input)
    local parts = { input.command or "" }
    if input.path then
      parts[#parts + 1] = input.path
    elseif input.tags then
      parts[#parts + 1] = table.concat(input.tags, ",")
    end
    return table.concat(parts, " ")
  end,

  -- Only a note is drawn as its file; errors, lists, notes read by tag and the
  -- like stay as written.
  restore = function(input, output, is_error, ctx)
    local by_tag = input.tags ~= nil and input.tags ~= "" and (type(input.tags) ~= "table" or #input.tags > 0)
    if not is_error and type(input.path) == "string" and input.path ~= "" then
      if input.command == "write" and input.content then
        return render_content(input.content, input.path, ctx)
      elseif input.command == "read" and not by_tag then
        return render_content(output, input.path, ctx)
      end
    end
    return ToolView.restore(output, ToolView.tool_opts(ctx, "other"))
  end,

  mutable_path = function(input, ctx)
    if (input.command ~= "write" and input.command ~= "delete") or type(input.path) ~= "string" then
      return nil
    end
    local dir = resolve_dir(ctx.cwd)
    if not dir then
      return nil
    end
    return helpers.safe_resolve(dir, input.path)
  end,

  handler = function(input, ctx)
    if type(input.tags) == "string" then
      input.tags = { input.tags }
    end
    local cwd, dir_err = ctx:resolve_path(".")
    local dir
    if cwd then
      dir, dir_err = resolve_dir(cwd)
    end
    local verr = helpers.validate_input(input, dir)
    if verr then
      return { llm_output = "error: " .. verr, is_error = true }
    end
    if not dir then
      return { llm_output = "error: " .. tostring(dir_err), is_error = true }
    end
    local cmd = input.command

    local result, err
    if cmd == "list" then
      result, err = helpers.format_list(dir, input.tags, ctx)
    elseif cmd == "read" then
      if input.tags and #input.tags > 0 then
        result, err = helpers.format_read(dir, input.tags, ctx)
      else
        result, err = cmd_read(input.path, dir, ctx)
      end
    elseif cmd == "write" then
      result, err = cmd_write(input.path, input.content, input.tags, dir, ctx)
    elseif cmd == "delete" then
      result, err = cmd_delete(input.path, dir)
    end
    if err then
      return { llm_output = "error: " .. err, is_error = true }
    end
    if cmd == "list" or cmd == "read" then
      return with_dir(result, dir)
    end
    return result
  end,
})

local function popup_build_items(dir)
  local groups, warnings = helpers.grouped_tags(dir)
  local items = {}
  for _, g in ipairs(groups) do
    for _, f in ipairs(g.files) do
      items[#items + 1] = {
        label = f.name,
        detail = "(" .. f.size .. " bytes)",
        section = g.tag,
        section_detail = "(" .. #g.files .. ")",
      }
    end
  end
  return items, warnings
end

makima.api.register_command({
  name = "/memory",
  description = "View, edit, and delete memory files",
  tui_only = true,
  handler = function()
    local dir = resolve_dir()
    if not dir then
      makima.notify("Cannot resolve memory directory")
      return
    end

    local items, warnings = popup_build_items(dir)
    if #items == 0 then
      makima.notify("No memories yet")
      return
    end
    if #warnings > 0 then
      makima.notify(#warnings .. " unreadable memory file(s)")
    end
    local last_cursor = 1
    while true do
      if last_cursor > #items then
        last_cursor = math.max(1, #items)
      end
      local event = makima.ui.open_list_picker(items, {
        title = " Memory Files ",
        cursor = last_cursor,
        submit_keys = { "ctrl+o" },
        footer = {
          { "Enter", "open" },
          { "Ctrl+O", "edit" },
          { "Ctrl+D", "delete" },
        },
      })

      if event.type == "close" then
        break
      end

      last_cursor = event.index
      if event.type == "choice" then
        local item = items[event.index]
        if item then
          local path = makima.fs.joinpath(dir, item.label)
          local code = makima.ui.open_editor(path)
          if code == 0 then
            items = popup_build_items(dir)
          end
        end
      elseif event.type == "delete" then
        local item = items[event.index]
        local ok, err = makima.fs.rm(makima.fs.joinpath(dir, item.label))
        if ok then
          makima.notify("Deleted " .. item.label)
          items = popup_build_items(dir)
          if #items == 0 then
            break
          end
        else
          makima.notify("Delete failed: " .. tostring(err))
        end
      else
        break
      end
    end
  end,
})
