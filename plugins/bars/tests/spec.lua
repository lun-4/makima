local bars = require("bars_items")
local th = require("makima.test_helpers")
local case, eq = th.case, th.eq

local SESSION = "s1"
local OTHER_SESSION = "s2"
local MAIN = "a1"
local CHILD = "a2"
local HOME = "/home/user"

local function text(content)
  if type(content) == "string" then
    return content
  end
  local parts = {}
  for _, span in ipairs(content) do
    parts[#parts + 1] = span[1]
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
    running_tasks = 0,
    tasks_key = "Ctrl+X",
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

case("subagent_badge", function()
  local child = agent_view({ agent = CHILD, name = "reviewer", subagent = true })
  local badge = bars.session_items(session_view(), child, HOME).badge
  eq(badge.content, "[↳ reviewer]")
  eq(badge.style, "accent")
  badge = bars.session_items(session_view(), agent_view(), HOME).badge
  eq(badge.content, "[Main]")
  eq(badge.style, "status_dim")
end)

case("cwd_collapses_home_and_names_the_branch", function()
  eq(bars.cwd_label(HOME .. "/projects/makima", "main", HOME), "~/projects/makima:main")
  eq(bars.cwd_label("/srv/makima", nil, HOME), "/srv/makima")
  eq(bars.cwd_label(HOME, nil, nil), HOME)
end)

-- The items of a quiet chat, in the new layout. Idle, it shows no spinner.
-- name: { bar, side, order, priority, truncate, min_width, pinned, text }
local DEFAULT_ITEMS = {
  model = { "bottom", "left", 10, 70, "start", 8, nil, "test-model" },
  context = { "bottom", "left", 40, 40, nil, nil, nil, "12.0k/200.0k (6%)" },
  cost = { "bottom", "left", 50, 35, nil, nil, nil, "$0.250" },
  mode = { "bottom", "right", 80, 80, nil, nil, nil, "build" },
  badge = { "top", "left", 10, 70, nil, nil, nil, "[Main]" },
  tasks = { "top", "left", 20, 30, nil, nil, nil, "(Ctrl+X to see tasks)" },
  permission = { "top", "right", 50, 80, nil, nil, true, "[normal]" },
  cwd = { "top", "right", 60, 60, "start", 8, nil, "~/projects/makima:main" },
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
  for name, item in pairs(bars.session_items(session, agent, HOME)) do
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
  expected.tasks = { "top", "left", 20, 30, nil, nil, nil, "(Ctrl+X to see 1 tasks)" }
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
    running_tasks = 1,
  })
  local built = all_items(agent, session)
  check_items(built, expected)
  eq(built.permission.style, "status_yolo")
  eq(built.spinner.content[1].style, "spinner")
end)

case("daemon_item_tells_whose_the_session_is_and_what_it_waits_for", function()
  local function shown(daemon)
    local daemon_item = bars.session_items(session_view({ daemon = daemon }), nil, HOME).daemon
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
  eq(bars.session_items(session_view({ total_cost = 1.5 }), nil, HOME).total_cost, nil)
  eq(bars.session_items(session_view({ total_cost = 1.5 }), nil, HOME).badge, nil)
end)

-- The plugin itself, against fake views and a recording bar.
local batches, autocmds, actions, seeded_sessions, seeded_agents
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
  batches, autocmds, actions = {}, {}, {}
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
  eq(batch[SESSION .. "/badge"].content, "[Main]")
end)

case("each_view_event_publishes_one_batch", function()
  setup(nil, nil)
  eq(#batches, 0, "nothing to seed without a UI")
  autocmds.SessionViewChanged({ data = session_view() })
  eq(#batches, 1)
  eq(batches[1][SESSION .. "/badge"], nil, "the badge waits for the active chat's view")
  autocmds.AgentViewChanged({ data = agent_view(), agent = handle(MAIN_REF) })
  eq(#batches, 2)
  eq(batches[2][MAIN .. "/mode"].content, "build")
  eq(batches[2][SESSION .. "/badge"].content, "[Main]")
  autocmds.AgentViewChanged({
    data = agent_view({ agent = CHILD, name = "reviewer", subagent = true }),
    agent = handle(CHILD_REF),
  })
  eq(#batches, 3)
  eq(batches[3][SESSION .. "/badge"], nil, "another chat leaves the session's items alone")
  eq(batches[3][CHILD .. "/model"].scope.agent, CHILD_REF)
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
  setup({ session_view() }, { { view = agent_view({ thinking_supported = true }), agent = MAIN_REF } })
  local batch = batches[1]
  local expected = {
    [MAIN .. "/mode"] = "mode_menu",
    [MAIN .. "/model"] = "model_picker",
    [MAIN .. "/thinking"] = "thinking_menu",
    [SESSION .. "/permission"] = "permission_menu",
    [SESSION .. "/badge"] = "tasks",
    [SESSION .. "/tasks"] = "tasks",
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
