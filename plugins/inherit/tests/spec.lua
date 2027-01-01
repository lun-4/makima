-- The inherit plugin's two pure layers: the per-harness transcript converters
-- and the small format helpers. `makima-lua/tests/session/inherit.rs` has the
-- discovery and the imports.

local H = require("inherit_helpers")
local T = require("inherit_transcripts")
local th = require("makima.test_helpers")

local case, eq = th.case, th.eq

local function roles(messages)
  local out = {}
  for _, message in ipairs(messages) do
    out[#out + 1] = message.role
  end
  return table.concat(out, ",")
end

local function kinds(message)
  local out = {}
  for _, block in ipairs(message.content) do
    out[#out + 1] = block.type
  end
  return table.concat(out, ",")
end

case("claude_keeps_anthropic_blocks", function()
  local jsonl = table.concat({
    '{"type":"user","message":{"role":"user","content":"hello"},"isSidechain":false}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"hi"},{"type":"tool_use","id":"t1","name":"read","input":{"path":"a"}}]}}',
    '{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"data"}]}}',
    '{"type":"custom-title","customTitle":"My chat"}',
  }, "\n")
  local result = T.claude(jsonl)
  eq(result.title, "My chat")
  eq(#result.messages, 3)
  eq(roles(result.messages), "user,assistant,user")
  eq(kinds(result.messages[2]), "thinking,text,tool_use")
  local block = result.messages[3].content[1]
  eq(block.type, "tool_result")
  eq(block.tool_use_id, "t1")
  eq(block.content, "data")
end)

case("converters_report_the_project_they_recorded", function()
  -- Claude puts cwd on every turn and must still keep the turns.
  local claude = T.claude(table.concat({
    '{"type":"user","cwd":"W:\\\\projects\\\\a","message":{"role":"user","content":"q"}}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"a"}]}}',
  }, "\n"))
  eq(claude.cwd, "W:\\projects\\a")
  eq(#claude.messages, 2)

  local omp = T.omp(table.concat({
    '{"type":"session","cwd":"W:\\\\projects\\\\b","title":"t"}',
    '{"type":"message","message":{"role":"user","content":[{"type":"text","text":"q"}]}}',
  }, "\n"))
  eq(omp.cwd, "W:\\projects\\b")

  -- Cline embeds the directory in the request text rather than a field.
  local cline = T.cline(
    '[{"type":"say","say":"api_req_started","text":"{\\"request\\":\\"Current Working Directory (w:/projects/c) Files\\"}"}]'
  )
  eq(cline.cwd, "w:/projects/c")

  -- Continue stores a workspace URI; decoding happens at the importer.
  local continue = T.continue(
    '{"history":[{"message":{"role":"user","content":"q"}}],"workspaceDirectory":"file:///w%3A/projects%2Fd"}'
  )
  eq(continue.cwd, "file:///w%3A/projects%2Fd")
end)

case("claude_skips_sidechains_and_meta", function()
  local jsonl = table.concat({
    '{"type":"user","isSidechain":true,"message":{"content":"subagent"}}',
    '{"type":"user","isMeta":true,"message":{"content":"meta"}}',
    '{"type":"user","message":{"content":"real"}}',
  }, "\n")
  local result = T.claude(jsonl)
  eq(#result.messages, 1)
  eq(result.messages[1].content[1].text, "real")
end)

case("codex_pairs_calls_with_outputs", function()
  local jsonl = table.concat({
    '{"type":"session_meta","payload":{"id":"x","cwd":"/tmp"}}',
    '{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"go"}]}}',
    '{"type":"response_item","payload":{"type":"function_call","call_id":"c1","name":"bash","arguments":"{\\"command\\":\\"ls\\"}"}}',
    '{"type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"ok"}}',
  }, "\n")
  local result = T.codex(jsonl)
  eq(#result.messages, 3)
  eq(roles(result.messages), "user,assistant,user")
  local call = result.messages[2].content[1]
  eq(call.type, "tool_use")
  eq(call.id, "c1")
  eq(call.input.command, "ls")
  eq(result.messages[3].content[1].tool_use_id, "c1")
end)

case("omp_maps_tool_result_role", function()
  local jsonl = table.concat({
    '{"type":"session","id":"s","cwd":"/tmp","title":"omp chat"}',
    '{"type":"message","message":{"role":"user","content":[{"type":"text","text":"hi"}]}}',
    '{"type":"message","message":{"role":"assistant","content":[{"type":"toolCall","id":"a","name":"bash","arguments":{"command":"ls"}}]}}',
    '{"type":"message","message":{"role":"toolResult","toolCallId":"a","isError":true,"content":[{"type":"text","text":"out"}]}}',
  }, "\n")
  local result = T.omp(jsonl)
  eq(result.title, "omp chat")
  eq(roles(result.messages), "user,assistant,user")
  eq(result.messages[3].content[1].type, "tool_result")
  eq(result.messages[3].content[1].tool_use_id, "a")
  eq(result.messages[3].content[1].content, "out")
  eq(result.messages[3].content[1].is_error, true)
end)

case("gemini_wraps_thoughts", function()
  local doc =
    '{"messages":[{"type":"user","content":"q"},{"type":"gemini","content":"a","thoughts":[{"description":"thinking"}],"toolCalls":[{"id":"g1","name":"x","args":{}}]}]}'
  local result = T.gemini(doc)
  eq(roles(result.messages), "user,assistant")
  eq(kinds(result.messages[2]), "thinking,text,tool_use")
end)

case("continue_reads_history", function()
  local doc =
    '{"title":"t","history":[{"message":{"role":"user","content":[{"type":"text","text":"q"}]}},{"message":{"role":"assistant","content":"a"}}]}'
  local result = T.continue(doc)
  eq(result.title, "t")
  eq(roles(result.messages), "user,assistant")
  eq(result.messages[2].content[1].text, "a")
end)

case("cline_keeps_turns_not_tool_chatter", function()
  local doc =
    '[{"type":"say","say":"task","text":"do it"},{"type":"say","say":"api_req_started","text":"{}"},{"type":"say","say":"text","text":"done"}]'
  local result = T.cline(doc)
  eq(result.title, "do it")
  eq(roles(result.messages), "user,assistant")
end)

case("copilot_replays_patch_log", function()
  -- Copilot appends requests as a one-element array (`v` is a list), then
  -- writes fields at the 0-based index it just added.
  local jsonl = table.concat({
    '{"kind":0,"v":{"requests":[],"sessionId":"s"}}',
    '{"kind":2,"k":["requests"],"v":[{"message":{"text":"q"},"response":[]}]}',
    '{"kind":2,"k":["requests",0,"response"],"v":[{"kind":"thinking","value":"why"}]}',
    '{"kind":2,"k":["requests",0,"response"],"v":[{"value":"answer","supportHtml":false}]}',
    '{"kind":1,"k":["customTitle"],"v":"copilot chat"}',
  }, "\n")
  local result = T.copilot(jsonl)
  eq(result.title, "copilot chat")
  eq(roles(result.messages), "user,assistant")
  eq(kinds(result.messages[2]), "thinking,text")
  eq(result.messages[2].content[2].text, "answer")
end)

case("toml_string_escapes_backslashes", function()
  eq(H.toml_string("C:\\Program Files\\x"), '"C:\\\\Program Files\\\\x"')
  eq(H.toml_string('a"b'), '"a\\"b"')
  eq(H.toml_string("line\nbreak"), '"line\\nbreak"')
end)

case("dir_from_uri_decodes_local_workspaces", function()
  eq(H.dir_from_uri("file:///w%3A/projects%2Dmakima"), "w:/projects-makima")
  eq(H.dir_from_uri("file:///home/x/My%20Project"), "/home/x/My Project")
  -- Remote and multi-root workspaces are not a local directory.
  eq(H.dir_from_uri("vscode-remote://wsl%2Bubuntu/home/x"), nil)
  eq(H.dir_from_uri("file:///c%3A/x.code-workspace"), "c:/x.code-workspace")
  eq(H.dir_from_uri(nil), nil)
end)

case("same_project_matches_only_this_project", function()
  eq(H.same_project({ encoded = "W--projects-makima" }, "w:/projects/makima"), true)
  eq(H.same_project({ encoded = "W--projects-other" }, "W:/projects/makima"), false)
  eq(H.same_project({ cwd = "W:\\projects\\makima\\" }, "w:/projects/makima"), true)
  eq(H.same_project({ cwd = "C:/elsewhere" }, "W:/projects/makima"), false)
  -- No recorded project: readable one at a time, never in bulk.
  eq(H.same_project({}, "W:/projects/makima"), false)
end)

case("merge_mcp_toml_appends_only_new", function()
  local existing = '[mcp.old]\ncommand = ["a"]\n'
  local servers = {
    old = { command = { "a" } },
    fresh = { command = { "b", "--flag" } },
  }
  local merged, added = H.merge_mcp_toml(existing, servers)
  eq(#added, 1)
  eq(added[1], "fresh")
  th.has(merged, "[mcp.old]")
  th.has(merged, "[mcp.fresh]")
  th.has(merged, 'command = ["b", "--flag"]')
end)

case("split_frontmatter_separates_body", function()
  local frontmatter, body = H.split_frontmatter("---\nname: x\ndescription: y\n---\n\nbody here\n")
  if not frontmatter then
    error("frontmatter should have been found")
  end
  th.has(frontmatter, "name: x")
  eq(body, "body here\n")
end)

case("split_frontmatter_without_header", function()
  local frontmatter, body = H.split_frontmatter("plain text")
  eq(frontmatter, "")
  eq(body, "plain text")
end)

case("preview_title_reads_the_transcript_head", function()
  local claude = table.concat({
    '{"type":"user","message":{"role":"user","content":"Fix the flaky session lock"},"isSidechain":false}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"on it"}]}}',
    -- A head cut mid-record loses only that record.
    '{"type":"user","message":{"role":"user","content":"trunc',
  }, "\n")
  eq(T.preview_title("claude", claude), "Fix the flaky session lock")
end)

case("preview_title_reads_a_whole_json_transcript", function()
  local continue_json = makima.json.encode({ title = "Wire the picker", history = {} })
  eq(T.preview_title("continue", continue_json), "Wire the picker")
  -- The same file cut short does not parse, so there is no title to show.
  eq(T.preview_title("continue", continue_json:sub(1, 20)), nil)
end)

case("recorded_cwd_reads_only_the_transcript_head", function()
  local codex = '{"type":"session_meta","payload":{"cwd":"/work/a"}}\n{"type":"response_item","pay'
  eq(T.recorded_cwd("codex", codex), "/work/a")
  local omp = '{"type":"title","title":"t"}\n{"type":"session","cwd":"/work/b"}\n'
  eq(T.recorded_cwd("omp", omp), "/work/b")
  local cline = [[[{"say":"api_req_started","text":"{\"request\":\"Current Working Directory (w:\\\\work\\\\c) Files]]
  eq(T.recorded_cwd("cline", cline), "w:/work/c")
  eq(T.recorded_cwd("claude", '{"type":"summary"}\n'), nil)
end)

case("title_falls_back_to_the_first_user_text", function()
  local converted = {
    messages = {
      { role = "assistant", content = { { type = "text", text = "not this" } } },
      { role = "user", content = { { type = "text", text = "  hello\n\t world  " } } },
    },
  }
  eq(T.title(converted), "hello world")
  eq(T.title({ title = "own title", messages = converted.messages }), "own title")
  eq(T.title({ title = "   ", messages = converted.messages }), "hello world")
  eq(T.title({ messages = {} }), nil)
end)

case("a_long_title_is_cut_between_characters", function()
  local title = T.title({ title = ("é"):rep(40) .. "x" })
  eq(title, ("é"):rep(30))
  title = T.title({ title = "a" .. ("é"):rep(40) })
  eq(title, "a" .. ("é"):rep(29))
end)

case("unix_seconds_reads_iso_times_and_numbers", function()
  eq(T.unix_seconds("1970-01-01T00:00:00Z"), 0)
  eq(T.unix_seconds("2024-02-29T12:00:00.5Z"), 1709208000)
  eq(T.unix_seconds("2024-02-29T14:00:00+02:00"), 1709208000)
  eq(T.unix_seconds("1969-12-31T23:00:00-01:00"), 0)
  eq(T.unix_seconds(1709208000), 1709208000)
  eq(T.unix_seconds(1709208000123), 1709208000)
  eq(T.unix_seconds("yesterday"), nil)
  eq(T.unix_seconds("2024-02-29T12:00:00 PST"), nil)
end)

case("converters_report_when_the_chat_began_and_ended", function()
  local claude = T.claude(table.concat({
    '{"type":"user","timestamp":"2024-02-29T12:00:10Z","message":{"role":"user","content":"q"}}',
    '{"type":"assistant","timestamp":"2024-02-29T12:00:00Z","message":{"role":"assistant","content":"a"}}',
  }, "\n"))
  eq(claude.started_at, 1709208000)
  eq(claude.ended_at, 1709208010)
  local cline = T.cline('[{"type":"say","say":"task","text":"q","ts":1709208000000}]')
  eq(cline.started_at, 1709208000)
  eq(T.claude('{"type":"user","message":{"role":"user","content":"q"}}').started_at, nil)
end)

case("a_skill_goes_only_into_its_own_folder", function()
  local project = makima.fs.joinpath(makima.uv.cwd(), "no-such-project")
  eq(
    H.skill_target(project, "review-code"),
    makima.fs.joinpath(project, ".makima", "skills", "review-code", "SKILL.md")
  )
  for _, name in ipairs({ "..", ".", "", "../escaped", "a/b", "a\\b", "/abs", "C:", ("x"):rep(65) }) do
    local path, err = H.skill_target(project, name)
    eq(path, nil)
    th.has(err, "not a plain folder name")
  end
end)
