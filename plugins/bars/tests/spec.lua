local bars = require("bars_items")
local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local SESSION = "s1"
local OTHER_SESSION = "s2"
local MAIN = "a1"
local CHILD = "a2"
local GRANDCHILD = "a3"
local HOME = "/home/user"

local function text(content)
  if type(content) == "string" then
    return content
  end
  local parts = {}
  for _, span in ipairs(content) do
    parts[#parts + 1] = span.text
      or span[1]
      or (span.countdown_to and "<countdown>")
      or (span.elapsed_since and "<elapsed>")
      or "<spinner>"
  end
  return table.concat(parts)
end

-- The chat of the old `status_bar.rs` fixture: mode build, model
-- test-model, 12k of 200k tokens, $0.250, thinking off on a model that
-- cannot think.
local function agent_view(fields)
  local view = {
    session_id = SESSION,
    agent = MAIN,
    name = "Main",
    subagent = false,
    finished = false,
    status = "idle",
    model = { id = "test-model", switch_queued = false },
    thinking = { kind = "off" },
    thinking_supported = false,
    fast = false,
    workflow = false,
    mode = { id = "build", label = "build" },
    context = { size = 12000, window = 200000 },
    cost = 0.25,
    auto_scroll = true,
    closed = false,
  }
  for key, value in pairs(fields or {}) do
    view[key] = value
  end
  return view
end

local function session_view(fields)
  local view = {
    session_id = SESSION,
    focused = true,
    title = "",
    displayed_agent = MAIN,
    active_agent = MAIN,
    yolo = false,
    restricted = false,
    storage = { connected = true },
    cwd = HOME .. "/projects/makima",
    branch = "main",
    chat_count = 1,
    restoring = false,
    closed = false,
  }
  for key, value in pairs(fields or {}) do
    view[key] = value
  end
  return view
end

case("format_tokens", function()
  eq(bars.format_tokens(999), "999")
  eq(bars.format_tokens(1000), "1.0k")
  eq(bars.format_tokens(12000), "12.0k")
  eq(bars.format_tokens(12250), "12.2k", "a tie rounds to even, as Rust's {:.1} does")
  eq(bars.format_tokens(200000), "200.0k")
  eq(bars.format_tokens(1500000), "1.5m")
end)

case("thinking_labels", function()
  local effort = { kind = "effort", level = "high" }
  eq(bars.thinking_label({ kind = "off" }, nil), nil)
  eq(bars.thinking_label({ kind = "off" }, false), nil)
  eq(bars.thinking_label({ kind = "off" }, true), "[thinking: off]")
  eq(bars.thinking_label({ kind = "adaptive" }, true), "[thinking]")
  eq(bars.thinking_label(effort, true), "[thinking: high]")
  eq(bars.thinking_label(effort, nil), "[thinking: high?]", "an unconfirmed level is pending")
  eq(bars.thinking_label({ kind = "budget", tokens = 1024 }, false), "[thinking: 1024]")
end)

case("bash_prefix", function()
  local mode = bars.agent_items(agent_view(), session_view({ input_prefix = "bash" })).mode
  eq(mode.content, "[BASH]")
  eq(mode.style, "mode_bash")
  mode = bars.agent_items(agent_view(), session_view()).mode
  eq(mode.content, "build")
  eq(mode.style, "mode_build")
end)

case("mode_styles", function()
  local function style(id)
    local view = agent_view({ mode = { id = id, label = id } })
    return bars.agent_items(view, session_view()).mode.style
  end
  eq(style("build"), "mode_build")
  eq(style("plan"), "mode_plan")
  eq(style("review"), "mode_custom")
end)

-- Views by agent id, as the plugin keeps them.
local function by_id(...)
  local agents = {}
  for _, view in ipairs({ ... }) do
    agents[view.agent] = view
  end
  return agents
end

-- Main, a child of it and a child of that, with the names given.
local function family(child, grandchild)
  return by_id(
    agent_view(),
    agent_view({ agent = CHILD, name = child, subagent = true, parent = MAIN }),
    agent_view({ agent = GRANDCHILD, name = grandchild, subagent = true, parent = CHILD })
  )
end

-- The breadcrumb's items: the ancestors', nil in the main chat, and the open
-- chat's.
local function crumbs(agents, fields)
  return bars.breadcrumb(session_view(fields), agents)
end

-- What the two items show side by side in full.
local function path_text(ancestors, current)
  return (ancestors and text(ancestors.content) .. " " or "") .. text(current.content)
end

-- The id of the one lit segment of {content}, or nil.
local function lit(content)
  local found
  for _, span in ipairs(content) do
    eq(span.bold == true, span.style == "accent", "a lit segment is bold and in the accent")
    if span.bold then
      eq(found, nil, "one segment is lit")
      found = span.id
    end
  end
  return found
end

local function ids(content)
  local found = {}
  for _, span in ipairs(content) do
    found[#found + 1] = span.id or "-"
  end
  return table.concat(found, " ")
end

local function shorter_texts(item)
  local shown = {}
  for _, content in ipairs(item.shorter) do
    shown[#shown + 1] = text(content)
  end
  return table.concat(shown, "\n")
end

case("breadcrumb_runs_from_main_to_the_open_chat", function()
  local agents = family("research", "grep callers")
  local ancestors, current = crumbs(agents, { active_agent = GRANDCHILD, displayed_agent = GRANDCHILD })
  eq(path_text(ancestors, current), "Main › research › grep callers")
  eq(ids(ancestors.content), "a1 - a2 -", "each agent is a segment of its own, and chevrons are not")
  eq(ids(current.content), "a3")
  eq(lit(ancestors.content), nil)
  eq(lit(current.content), GRANDCHILD)
  eq(path_text(crumbs(agents, { active_agent = CHILD, displayed_agent = CHILD })), "Main › research")
end)

case("breadcrumb_lights_the_main_chat_alone", function()
  local ancestors, current = crumbs(family("research", "grep callers"))
  eq(ancestors, nil)
  eq(text(current.content), "Main")
  eq(lit(current.content), MAIN, "the chat on screen is lit, whichever it is")
  eq(#current.shorter, 0)
  _, current = crumbs(family("research", "grep callers"), { displayed_agent = CHILD })
  eq(lit(current.content), nil, "a preview of another chat")
end)

case("previewing_lights_another_segment_of_the_same_path", function()
  local agents = family("research", "grep callers")
  agents.other = agent_view({ agent = "other", name = "other", subagent = true, parent = MAIN })
  local function preview(shown)
    local ancestors, current = crumbs(agents, { active_agent = GRANDCHILD, displayed_agent = shown })
    eq(path_text(ancestors, current), "Main › research › grep callers")
    eq(lit(current.content), nil)
    return lit(ancestors.content)
  end
  eq(preview(MAIN), MAIN)
  eq(preview(CHILD), CHILD)
  eq(preview("other"), nil, "a chat off the path lights nothing")
end)

case("ancestors_shorten_then_collapse", function()
  local agents = family("research", "grep every caller")
  local ancestors, current = crumbs(agents, { active_agent = GRANDCHILD, displayed_agent = GRANDCHILD })
  eq(
    shorter_texts(ancestors),
    table.concat({
      "Main › resear… ›",
      "Main › resea… ›",
      "Main › rese… ›",
      "Main › res… ›",
      "Main › … ›",
      "… ›",
    }, "\n")
  )
  eq(shorter_texts(current), "grep every call…")
  eq(ids(current.shorter[1]), GRANDCHILD)
  eq(lit(current.shorter[1]), GRANDCHILD)
end)

case("the_path_gives_way_between_the_folder_and_the_branch", function()
  local agents = family("research", "grep callers")
  local items = bars.session_items(session_view({ active_agent = GRANDCHILD }), agents, HOME)
  local order = { "folder", "ancestors", "branch", "current" }
  for index = 2, #order do
    local first, second = order[index - 1], order[index]
    eq(items[first].priority < items[second].priority, true, first .. " before " .. second)
  end
end)

case("a_collapsed_mark_stands_for_the_nearest_hidden_ancestor", function()
  local agents = family("research", "grep callers")
  local function mark(shown)
    local ancestors = crumbs(agents, { active_agent = GRANDCHILD, displayed_agent = shown })
    return ancestors.shorter[#ancestors.shorter]
  end
  eq(ids(mark(GRANDCHILD)), "a2 -")
  eq(lit(mark(MAIN)), CHILD, "the mark lights for any chat it hides")
end)

case("breadcrumb_cuts_by_display_width", function()
  local function open(name)
    local _, current = crumbs(family(name, "x"), { active_agent = CHILD, displayed_agent = CHILD })
    return current
  end
  local wide = open("研究する人研究する人")
  eq(text(wide.shorter[#wide.shorter]), "研究する人研究…")
  local emoji = open(string.rep("❤️", 30)).shorter[1]
  eq(makima.ui.display_width(text(emoji)), 59, "an emoji counts as wide as it is drawn")
  eq(text(open(string.rep("n", 72)).content), string.rep("n", 72), "a long name shows whole")
  eq(text(open(string.rep("n", 1000)).content), string.rep("n", 299) .. "…", "a runaway name has a limit")
end)

case("active_count_covers_every_agent_of_the_session", function()
  local function count(...)
    return bars.session_items(session_view(), by_id(...), HOME).active
  end
  local main = agent_view({ status = "streaming" })
  local child = agent_view({ agent = CHILD, subagent = true, status = "streaming" })
  local idle = agent_view({ agent = GRANDCHILD, subagent = true })
  local elsewhere = agent_view({ agent = "a4", session_id = OTHER_SESSION, status = "streaming" })
  eq(count(agent_view(), idle, elsewhere), nil)
  eq(text(count(main, idle, elsewhere).content), "1<spinner>")
  eq(text(count(main, child, idle, elsewhere).content), "2<spinner>")
  eq(count(main).style, "spinner", "the same colour as the bottom bar's spinner")
end)

case("folder_collapses_home_and_joins_the_branch", function()
  eq(bars.folder_label(HOME .. "/projects/makima", HOME), "~/projects/makima")
  eq(bars.folder_label("/srv/makima", HOME), "/srv/makima")
  eq(bars.folder_label(HOME, nil), HOME)
  local items = bars.session_items(session_view({ branch = false }), by_id(agent_view()), HOME)
  eq(items.branch, nil)
  eq(items.folder.joined, nil)
  eq(text(items.folder.content), "~/projects/makima", "no colon without a branch")
end)

-- The items of a quiet chat, in the new layout. Idle, it shows no spinner.
-- name: { bar, side, order, priority, truncate, min_width, pinned, text }
local DEFAULT_ITEMS = {
  model = { "bottom", "left", 10, 70, "start", 8, nil, "test-model" },
  context = { "bottom", "left", 40, 40, nil, nil, nil, "12.0k/200.0k (6%)" },
  cost = { "bottom", "left", 50, 35, nil, nil, nil, "$0.250" },
  mode = { "bottom", "right", 80, 80, nil, nil, nil, "build" },
  current = { "top", "left", 15, 70, nil, nil, nil, "Main" },
  permission = { "top", "right", 50, 80, nil, nil, true, "[normal]" },
  folder = { "top", "right", 60, 55, "start", 8, nil, "~/projects/makima:" },
  branch = { "top", "right", 61, 60, "end", 8, nil, "main" },
}

local function check_items(built, expected)
  for name, item in pairs(built) do
    local want = expected[name]
    if not want then
      error("unexpected item " .. name)
    end
    local got = { item.bar, item.side, item.order, item.priority, item.truncate, item.min_width, item.pinned }
    for index = 1, 7 do
      eq(got[index], want[index], name .. " field " .. index)
    end
    eq(text(item.content), want[8], name)
  end
  for name in pairs(expected) do
    if not built[name] then
      error("missing item " .. name)
    end
  end
end

local function all_items(agent, session)
  local built = bars.agent_items(agent, session)
  for name, item in pairs(bars.session_items(session, by_id(agent), HOME)) do
    built[name] = item
  end
  return built
end

case("default_items_in_the_new_layout", function()
  check_items(all_items(agent_view(), session_view()), DEFAULT_ITEMS)
end)

case("every_item_in_place", function()
  local expected = table.clone(DEFAULT_ITEMS)
  expected.model = { "bottom", "left", 10, 70, "start", 8, nil, "test-model [switch queued]" }
  expected.thinking = { "bottom", "left", 20, 60, nil, nil, nil, "[thinking: high]" }
  expected.fast = { "bottom", "left", 30, 60, nil, nil, nil, "[fast]" }
  expected.spinner = { "bottom", "left", 60, 65, nil, nil, nil, "<spinner>" }
  expected.retry = { "bottom", "left", 70, 30, "end", nil, nil, "rate limited · retrying in <countdown> (#2)" }
  expected.auto_scroll = { "bottom", "right", 40, 50, nil, nil, nil, "auto-scroll paused" }
  expected.workflow = { "bottom", "right", 70, 60, nil, nil, nil, "[workflow]" }
  expected.storage = { "top", "right", 10, 50, "end", nil, nil, "storage disconnected <elapsed>: disk full" }
  expected.save_error = { "top", "right", 20, 50, "end", nil, nil, "Session not saved" }
  expected.total_cost = { "top", "right", 30, 40, nil, nil, nil, "Σ$1.500" }
  expected.restricted = { "top", "right", 40, 80, nil, nil, true, "[restricted]" }
  expected.permission = { "top", "right", 50, 80, nil, nil, true, "[yolo]" }
  expected.active = { "top", "left", 20, 65, nil, nil, nil, "1<spinner>" }
  local agent = agent_view({
    status = "streaming",
    model = { id = "test-model", switch_queued = true },
    thinking = { kind = "effort", level = "high" },
    thinking_supported = true,
    fast = true,
    workflow = true,
    auto_scroll = false,
    retry = { message = "rate limited", attempt = 2, deadline_ms = 5 },
  })
  local session = session_view({
    yolo = true,
    restricted = true,
    storage = { connected = false, since_ms = 1, refusal = "disk full" },
    save_error = "Session not saved",
    total_cost = 1.5,
    chat_count = 2,
  })
  local built = all_items(agent, session)
  check_items(built, expected)
  eq(built.permission.style, "status_yolo")
  eq(built.spinner.content[1].style, "spinner")
end)

case("daemon_item_tells_whose_the_session_is_and_what_it_waits_for", function()
  local function shown(daemon)
    local daemon_item = bars.session_items(session_view({ daemon = daemon }), {}, HOME).daemon
    return daemon_item and daemon_item.content
  end
  eq(shown(nil), nil)
  eq(shown({ status = "pending", waiting_for = {} }), "[to daemon]")
  eq(shown({ status = "pending", waiting_for = { "bash: make" } }), "[to daemon, after bash: make]")
  eq(shown({ status = "pending", waiting_for = { "a", "b", "c" } }), "[to daemon, after a and 2 more]")
  eq(shown({ status = "attached", waiting_for = {} }), "[daemon]")
end)

case("spinner_only_while_busy", function()
  eq(bars.agent_items(agent_view(), session_view()).spinner, nil)
  local spinner = bars.agent_items(agent_view(), session_view({ restoring = true })).spinner
  eq(spinner.content[1].spinner, true)
  eq(spinner.content[1].style, "status_notice")
end)

case("session_total_needs_another_chat", function()
  eq(bars.session_items(session_view({ total_cost = 1.5 }), {}, HOME).total_cost, nil)
end)

-- The plugin itself, against fake views and a recording bar.
local batches, autocmds, actions, notices, seeded_sessions, seeded_agents
local MAIN_REF, CHILD_REF = { ref = MAIN }, { ref = CHILD }

makima.uv.os_homedir = function()
  return HOME
end
makima.ui.session_views = function()
  return seeded_sessions
end
makima.ui.agent_views = function()
  return seeded_agents
end
makima.ui.bar.update = function(batch)
  batches[#batches + 1] = batch
  return true
end
makima.ui.action = function(name, opts)
  actions[#actions + 1] = { name, opts.anchor }
  return true
end
makima.ui.focus_agent = function(ref)
  actions[#actions + 1] = { "focus_agent", nil, ref }
  return true
end
makima.notify = function(message)
  notices[#notices + 1] = message
  return true
end
makima.api.create_autocmd = function(event, spec)
  autocmds[event] = spec.callback
end

local function handle(ref)
  return {
    ref = function()
      return ref
    end,
  }
end

local function setup(sessions, agents)
  batches, autocmds, actions, notices = {}, {}, {}, {}
  seeded_sessions, seeded_agents = sessions, agents
  load_plugin()
end

local function count(batch)
  local n = 0
  for _ in pairs(batch) do
    n += 1
  end
  return n
end

case("seeds_from_view_lists", function()
  setup({ session_view() }, { { view = agent_view(), agent = MAIN_REF } })
  eq(#batches, 1)
  local batch = batches[1]
  eq(batch[MAIN .. "/model"].scope.agent, MAIN_REF)
  eq(batch[SESSION .. "/permission"].scope.session, SESSION)
  eq(text(batch[SESSION .. "/current"].content), "Main")
end)

case("a_session_with_the_id_of_its_agent_keeps_both_items", function()
  local session = { active_agent = SESSION, displayed_agent = SESSION }
  local agent = { agent = SESSION }
  setup({ session_view(session) }, { { view = agent_view(agent), agent = MAIN_REF } })
  autocmds.AgentViewChanged({ data = agent_view(agent), agent = handle(MAIN_REF) })
  autocmds.SessionViewChanged({ data = session_view(session) })
  eq(batches[1][SESSION .. "/model"].scope.agent, MAIN_REF)
  eq(batches[1][SESSION .. "/permission"].scope.session, SESSION)
  for _, batch in ipairs(batches) do
    for id, item in pairs(batch) do
      eq(item ~= false, true, id)
    end
  end
end)

case("each_view_event_publishes_one_batch", function()
  setup(nil, nil)
  eq(#batches, 0, "nothing to seed without a UI")
  autocmds.SessionViewChanged({ data = session_view() })
  eq(#batches, 1)
  eq(batches[1][SESSION .. "/current"], nil, "the breadcrumb waits for the active chat's view")
  autocmds.AgentViewChanged({ data = agent_view(), agent = handle(MAIN_REF) })
  eq(#batches, 2)
  eq(batches[2][MAIN .. "/mode"].content, "build")
  eq(text(batches[2][SESSION .. "/current"].content), "Main")
  local child = { agent = CHILD, name = "reviewer", subagent = true, parent = MAIN }
  autocmds.AgentViewChanged({ data = agent_view(child), agent = handle(CHILD_REF) })
  eq(#batches, 3)
  eq(batches[3][CHILD .. "/model"].scope.agent, CHILD_REF)
  child.cost = 9
  autocmds.AgentViewChanged({ data = agent_view(child), agent = handle(CHILD_REF) })
  eq(batches[4][SESSION .. "/current"], nil, "what the top bar does not show leaves it alone")
  child.status = "streaming"
  autocmds.AgentViewChanged({ data = agent_view(child), agent = handle(CHILD_REF) })
  eq(text(batches[5][SESSION .. "/active"].content), "1<spinner>", "another chat counts too")
  child.closed = true
  autocmds.AgentViewChanged({ data = agent_view(child), agent = handle(CHILD_REF) })
  eq(batches[6][SESSION .. "/active"], false)
end)

local function shown_path(batch)
  return path_text(batch[SESSION .. "/ancestors"], batch[SESSION .. "/current"])
end

case("renaming_an_ancestor_redraws_the_breadcrumb", function()
  local child = { agent = CHILD, name = "reviewer", subagent = true, parent = MAIN }
  setup({ session_view({ active_agent = CHILD, displayed_agent = CHILD }) }, {
    { view = agent_view(), agent = MAIN_REF },
    { view = agent_view(child), agent = CHILD_REF },
  })
  eq(shown_path(batches[1]), "Main › reviewer")
  autocmds.AgentViewChanged({ data = agent_view({ name = "Root" }), agent = handle(MAIN_REF) })
  eq(shown_path(batches[2]), "Root › reviewer")
end)

case("a_parent_that_arrives_late_extends_the_breadcrumb", function()
  local child = { agent = CHILD, name = "reviewer", subagent = true }
  setup({ session_view({ active_agent = CHILD, displayed_agent = CHILD }) }, {
    { view = agent_view(), agent = MAIN_REF },
    { view = agent_view(child), agent = CHILD_REF },
  })
  eq(shown_path(batches[1]), "reviewer")
  child.parent = MAIN
  autocmds.AgentViewChanged({ data = agent_view(child), agent = handle(CHILD_REF) })
  eq(shown_path(batches[2]), "Main › reviewer")
end)

case("a_breadcrumb_click_switches_and_the_open_chat_toggles_the_switcher", function()
  local child = { agent = CHILD, name = "reviewer", subagent = true, parent = MAIN }
  setup({ session_view({ active_agent = CHILD, displayed_agent = CHILD }) }, {
    { view = agent_view(), agent = MAIN_REF },
    { view = agent_view(child), agent = CHILD_REF },
  })
  local ancestors, current = batches[1][SESSION .. "/ancestors"], batches[1][SESSION .. "/current"]
  eq(ancestors.over_tasks, true)
  eq(current.over_tasks, true)
  ancestors.on_click(MAIN)
  eq(actions[1][1], "focus_agent")
  eq(actions[1][3], MAIN_REF)
  current.on_click(CHILD)
  eq(actions[2][1], "tasks")
  eq(#actions, 2)
end)

case("a_breadcrumb_click_on_something_that_just_closed_says_so", function()
  local child = agent_view({ agent = CHILD, name = "reviewer", subagent = true, parent = MAIN })
  local session = session_view({ active_agent = CHILD, displayed_agent = CHILD })
  setup({ session }, { { view = agent_view(), agent = MAIN_REF }, { view = child, agent = CHILD_REF } })
  local ancestors, current = batches[1][SESSION .. "/ancestors"], batches[1][SESSION .. "/current"]
  autocmds.AgentViewChanged({ data = agent_view({ closed = true }), agent = handle(MAIN_REF) })
  ancestors.on_click(MAIN)
  autocmds.SessionViewChanged({ data = session_view({ closed = true }) })
  current.on_click(CHILD)
  eq(#actions, 0)
  eq(#notices, 2)
end)

case("dropped_items_are_cleared", function()
  setup({ session_view() }, { { view = agent_view({ auto_scroll = false }), agent = MAIN_REF } })
  eq(batches[1][MAIN .. "/auto_scroll"].content, "auto-scroll paused")
  autocmds.AgentViewChanged({ data = agent_view(), agent = handle(MAIN_REF) })
  eq(batches[2][MAIN .. "/auto_scroll"], false)
end)

case("session_changes_restage_its_chats_only_when_they_read_it", function()
  setup({ session_view() }, { { view = agent_view(), agent = MAIN_REF } })
  autocmds.SessionViewChanged({ data = session_view({ yolo = true }) })
  eq(batches[2][MAIN .. "/mode"], nil)
  eq(batches[2][SESSION .. "/permission"].content, "[yolo]")
  autocmds.SessionViewChanged({ data = session_view({ yolo = true, input_prefix = "bash" }) })
  eq(batches[3][MAIN .. "/mode"].content, "[BASH]")
end)

case("closed_views_clear_their_items", function()
  setup({ session_view(), session_view({ session_id = OTHER_SESSION, focused = false }) }, {
    { view = agent_view(), agent = MAIN_REF },
    { view = agent_view({ agent = CHILD }), agent = CHILD_REF },
  })
  autocmds.AgentViewChanged({ data = agent_view({ agent = CHILD, closed = true }), agent = handle(CHILD_REF) })
  local batch = batches[2]
  eq(batch[CHILD .. "/model"], false)
  eq(batch[MAIN .. "/model"], nil)
  autocmds.SessionViewChanged({ data = session_view({ closed = true }) })
  batch = batches[3]
  eq(batch[SESSION .. "/permission"], false)
  eq(batch[MAIN .. "/model"], false)
  eq(batch[OTHER_SESSION .. "/permission"], nil, "another session keeps its items")
  for _, cleared in pairs(batch) do
    eq(cleared, false)
  end
  eq(count(batch) > 0, true)
end)

case("clicks_run_the_item_action_anchored_to_it", function()
  local main = agent_view({ thinking_supported = true, status = "streaming" })
  setup({ session_view() }, { { view = main, agent = MAIN_REF } })
  local batch = batches[1]
  batch[SESSION .. "/current"] = nil
  local expected = {
    [MAIN .. "/mode"] = "mode_menu",
    [MAIN .. "/model"] = "model_picker",
    [MAIN .. "/thinking"] = "thinking_menu",
    [SESSION .. "/permission"] = "permission_menu",
    [SESSION .. "/active"] = "tasks",
  }
  for id, item in pairs(batch) do
    eq(item.on_click ~= nil, expected[id] ~= nil, id)
  end
  for id, action in pairs(expected) do
    actions = {}
    batch[id].on_click()
    eq(actions[1][1], action, id)
    eq(actions[1][2], id)
  end
end)

th.report()
